/*
 * Table chrome that is page-level rather than view-level: the density preference,
 * the search-box affordances and the keyboard shortcuts.
 *
 * These bind once against the document and survive htmx swaps, so nothing needs
 * re-wiring when a view is replaced.
 */

const DENSITY_KEY = 'moat-density';
const COMPACT_CLASS = 'density-compact';

function applyDensity(density) {
    document.documentElement.classList.toggle(COMPACT_CLASS, density === 'compact');
}

function currentDensity() {
    return document.documentElement.classList.contains(COMPACT_CLASS) ? 'compact' : 'comfortable';
}

function toggleDensity() {
    const next = currentDensity() === 'compact' ? 'comfortable' : 'compact';
    localStorage.setItem(DENSITY_KEY, next);
    applyDensity(next);
}

/* The "/" hint is swapped for a clear button once there is a term to clear. */
function syncSearchAffordances(input) {
    const wrapper = input.closest('.relative');
    if (!wrapper) {
        return;
    }

    const hasValue = input.value.length > 0;
    const hint = wrapper.querySelector('[data-moat-search-hint]');
    const clear = wrapper.querySelector('[data-moat-search-clear]');

    if (hint) {
        hint.classList.toggle('hidden', hasValue || document.activeElement === input);
        hint.classList.toggle('sm:inline-block', !hasValue && document.activeElement !== input);
    }
    if (clear) {
        clear.classList.toggle('hidden', !hasValue);
    }
}

function syncAllSearchAffordances() {
    document.querySelectorAll('[data-moat-search]').forEach(syncSearchAffordances);
}

/* Empty-state "Clear filters": one request with both the search and the filters
   cleared, rather than two racing ones. */
function clearSearchAndFilters(prefix) {
    const input = document.getElementById(prefix + '-search');
    if (!document.getElementById(prefix + '-filter-form') || !window.moatClearFilters) {
        window.moatClearSearch(prefix);
        return;
    }
    if (input) {
        input.value = '';
        syncSearchAffordances(input);
    }
    window.moatClearFilters(prefix);
}

window.moatClearSearch = function moatClearSearch(prefix) {
    const input = document.getElementById(prefix + '-search');
    if (!input) {
        return;
    }
    input.value = '';
    syncSearchAffordances(input);
    // htmx listens for keyup on the input; dispatching one re-runs the query
    input.dispatchEvent(new Event('search', {bubbles: true}));
    input.focus();
};

function visibleSearchInput() {
    return Array.from(document.querySelectorAll('[data-moat-search]'))
        .find((input) => input.offsetParent !== null);
}

function isTypingTarget(element) {
    if (!element) {
        return false;
    }
    return element.isContentEditable
        || ['INPUT', 'TEXTAREA', 'SELECT'].includes(element.tagName);
}

applyDensity(localStorage.getItem(DENSITY_KEY));

document.addEventListener('click', (event) => {
    if (event.target.closest('[data-moat-density-toggle]')) {
        toggleDensity();
        return;
    }

    const clearSearch = event.target.closest('[data-moat-search-clear]');
    if (clearSearch) {
        window.moatClearSearch(clearSearch.dataset.moatSearchClear);
        return;
    }

    const clearAll = event.target.closest('[data-moat-clear-all]');
    if (clearAll) {
        clearSearchAndFilters(clearAll.dataset.moatClearAll);
        return;
    }

    // links into a view's search: a workflow name, a graph box, a "queued by #id"
    const searchLink = event.target.closest('[data-moat-search-for]');
    if (searchLink) {
        searchFor(searchLink.dataset.moatSearchFor, searchLink.dataset.term);
        return;
    }

    // a status badge adds that status to the status toggles
    const statusFilter = event.target.closest('[data-moat-status-filter]');
    if (statusFilter) {
        const box = document.querySelector('input[name="status"][value="' + CSS.escape(statusFilter.dataset.moatStatusFilter) + '"]');
        if (box && !box.checked) {
            box.checked = true;
            box.dispatchEvent(new Event('change', {bubbles: true}));
        }
        return;
    }

    const toggleRow = event.target.closest('[data-moat-toggle]');
    if (toggleRow) {
        setRowExpanded(toggleRow, document.getElementById(toggleRow.dataset.moatToggle).classList.contains('hidden'));
    }
});

function searchFor(prefix, term) {
    const input = document.getElementById(prefix + '-search');
    if (!input) {
        return;
    }
    input.value = term;
    syncSearchAffordances(input);
    input.dispatchEvent(new Event('search', {bubbles: true}));
    input.scrollIntoView({block: 'nearest', behavior: 'smooth'});
}

/* Expandable rows (workflow runs). The detail row's content is reloaded on every
   open, so a run still in flight shows its latest steps. Open rows are remembered
   so a table refresh puts them back. */
const expandedRows = new Set();

function setRowExpanded(row, expanded) {
    const detailId = row.dataset.moatToggle;
    document.getElementById(detailId).classList.toggle('hidden', !expanded);
    row.querySelectorAll('[aria-expanded]').forEach((el) => el.setAttribute('aria-expanded', String(expanded)));
    if (expanded) {
        expandedRows.add(detailId);
        if (row.dataset.moatLoadUrl) {
            window.htmx.ajax('GET', row.dataset.moatLoadUrl, {target: row.dataset.moatLoadTarget, swap: 'innerHTML'});
        }
    } else {
        expandedRows.delete(detailId);
    }
}

// only rows the swap re-rendered come back hidden; reopening those (and not the
// ones already open) also keeps the steps load itself from re-triggering this
document.body.addEventListener('htmx:afterSwap', () => {
    expandedRows.forEach((detailId) => {
        const row = document.querySelector('[data-moat-toggle="' + CSS.escape(detailId) + '"]');
        if (!row) {
            expandedRows.delete(detailId);
        } else if (document.getElementById(detailId).classList.contains('hidden')) {
            setRowExpanded(row, true);
        }
    });
});

/* Self-refreshing tables ([data-moat-poll]) keep the reader's scroll position. */
let polledScrollTop = null;

document.body.addEventListener('htmx:beforeSwap', (event) => {
    const scroller = event.detail.target.querySelector('[data-moat-scroll]');
    polledScrollTop = event.detail.requestConfig.elt.matches('[data-moat-poll]') && scroller ? scroller.scrollTop : null;
});

document.body.addEventListener('htmx:afterSwap', (event) => {
    const scroller = event.detail.target.querySelector('[data-moat-scroll]');
    if (polledScrollTop !== null && scroller) {
        scroller.scrollTop = polledScrollTop;
    }
});

/* <details data-moat-remember> keep their open state per browser. */
function restoreDetails() {
    document.querySelectorAll('details[data-moat-remember]').forEach((details) => {
        details.open = localStorage.getItem('moat-open-' + details.id) === 'true';
    });
}

// toggle does not bubble, so listen in the capture phase
document.addEventListener('toggle', (event) => {
    if (event.target.matches('details[data-moat-remember]')) {
        localStorage.setItem('moat-open-' + event.target.id, String(event.target.open));
    }
}, true);

document.body.addEventListener('htmx:afterSettle', restoreDetails);

document.addEventListener('input', (event) => {
    if (event.target.matches('[data-moat-search]')) {
        syncSearchAffordances(event.target);
    }
});

document.addEventListener('focusin', (event) => {
    if (event.target.matches('[data-moat-search]')) {
        syncSearchAffordances(event.target);
    }
});

document.addEventListener('focusout', (event) => {
    if (event.target.matches('[data-moat-search]')) {
        setTimeout(() => syncSearchAffordances(event.target), 0);
    }
});

document.addEventListener('keydown', (event) => {
    // "/" focuses search, unless the user is already typing somewhere
    if (event.key === '/' && !isTypingTarget(event.target)) {
        const input = visibleSearchInput();
        if (input) {
            event.preventDefault();
            input.focus();
            input.select();
        }
        return;
    }

    if (event.key === 'Escape' && event.target.matches('[data-moat-search]')) {
        if (event.target.value) {
            event.preventDefault();
            const prefix = event.target.id.replace(/-search$/, '');
            window.moatClearSearch(prefix);
        } else {
            event.target.blur();
        }
    }
});

// views arrive via htmx, so re-sync after every swap
document.body.addEventListener('htmx:afterSwap', syncAllSearchAffordances);
document.addEventListener('DOMContentLoaded', syncAllSearchAffordances);

export {applyDensity, toggleDensity};

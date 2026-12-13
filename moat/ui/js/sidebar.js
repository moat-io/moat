const sidebar = document.getElementById('sidebar');

if (sidebar) {
    const toggleSidebarMobileEl = document.getElementById('toggleSidebarMobile');
    const sidebarBackdrop = document.getElementById('sidebarBackdrop');
    const toggleSidebarMobileHamburger = document.getElementById('toggleSidebarMobileHamburger');
    const toggleSidebarMobileClose = document.getElementById('toggleSidebarMobileClose');

    const toggleSidebarMobile = () => {
        const opening = sidebar.classList.toggle('hidden') === false;
        sidebarBackdrop.classList.toggle('hidden');
        toggleSidebarMobileHamburger.classList.toggle('hidden');
        toggleSidebarMobileClose.classList.toggle('hidden');
        toggleSidebarMobileEl.setAttribute('aria-expanded', String(opening));
    }

    toggleSidebarMobileEl.addEventListener('click', toggleSidebarMobile);
    sidebarBackdrop.addEventListener('click', toggleSidebarMobile);

    // marks the link for the view in the address bar; "/" opens on principals
    const markActiveLink = () => {
        const path = location.pathname === '/' ? '/principals/' : location.pathname;
        sidebar.querySelectorAll('[data-moat-nav]').forEach((link) => {
            if (path.startsWith(link.getAttribute('href'))) {
                link.setAttribute('aria-current', 'page');
            } else {
                link.removeAttribute('aria-current');
            }
        });
    }

    markActiveLink();
    document.body.addEventListener('htmx:pushedIntoHistory', markActiveLink);
    document.body.addEventListener('htmx:historyRestore', markActiveLink);
    window.addEventListener('popstate', markActiveLink);
}

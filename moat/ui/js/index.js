import './sidebar.js';
import './dark-mode.js';
import './flowbite.js'
import './toast.js'
import './tables.js'
import './editor.js'
import './htmxImport.js'
import 'htmx-ext-json-enc'
import {onPillDrop, onPillDragStart} from './policyBuilder.js'
import {formatTimestamp, timeAgo} from './timestamps.js'

document.body.addEventListener("initialiseFlowbite", function(evt){
    initFlowbite();
})

// any swap can bring timestamps, including ones (like self-refreshing tables) that skip Flowbite
document.body.addEventListener("htmx:afterSettle", renderTimestamps)

// HTMX expects some functions to be available on the global (window) scope
window.onPillDrop = onPillDrop;
window.onPillDragStart = onPillDragStart;

function renderTimestamps() {
    // Render relative time
    document.querySelectorAll('.timeago').forEach(el => {
        el.textContent = timeAgo(new Date(el.dataset.time));
    });

    // Render full timestamp with timezone
    document.querySelectorAll('.full-timestamp').forEach(el => {
        el.textContent = formatTimestamp(new Date(el.dataset.time));
    });
}

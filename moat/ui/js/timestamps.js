/*
 * Timestamp formatting on the platform's Intl APIs, in the browser's timezone.
 * One format everywhere: YYYY-MM-DD HH:mm:ss +HH:MM.
 */

const pad = (n) => String(Math.abs(n)).padStart(2, '0');

function formatTimestamp(date) {
    const offset = -date.getTimezoneOffset();
    const sign = offset >= 0 ? '+' : '-';
    return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())} `
        + `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())} `
        + `${sign}${pad(Math.trunc(offset / 60))}:${pad(offset % 60)}`;
}

const UNITS = [
    ['year', 365 * 24 * 3600],
    ['month', 30 * 24 * 3600],
    ['day', 24 * 3600],
    ['hour', 3600],
    ['minute', 60],
    ['second', 1],
];
const relative = new Intl.RelativeTimeFormat(undefined, {numeric: 'auto'});

function timeAgo(date, now = new Date()) {
    const seconds = Math.round((date - now) / 1000);
    const [unit, size] = UNITS.find(([, size]) => Math.abs(seconds) >= size) || UNITS[UNITS.length - 1];
    return relative.format(Math.round(seconds / size), unit);
}

export {formatTimestamp, timeAgo};

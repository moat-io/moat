let hideTimer;

document.body.addEventListener("toast_success", function(evt){
    showSuccessToast(evt.detail.message);
})

function showSuccessToast(message){
    const toastElement = document.getElementById('toast-success');
    // Flowbite's dismiss button leaves `hidden` and `opacity-0` behind
    toastElement.classList.remove('invisible', 'hidden', 'opacity-0');

    const toastElementContent = document.getElementById('toast-success-content');
    toastElementContent.innerText = message

    clearTimeout(hideTimer);
    hideTimer = setTimeout(hideSuccessToast, 1500);
}

function hideSuccessToast(){
    const $targetEl = document.getElementById('toast-success');
    $targetEl.classList.add('invisible');
}

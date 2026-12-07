/**
 * High-Aesthetic Glassmorphism Toast Notification Hub.
 */

class LMSToaster {
  static showToast(title, message, type = 'info', durationMs = 4000) {
    let container = document.getElementById('lms-toast-container');
    if (!container) {
      container = document.createElement('div');
      container.id = 'lms-toast-container';
      container.className = 'toast-container-fixed';
      document.body.appendChild(container);
    }

    const toast = document.createElement('div');
    toast.className = `lms-toast lms-toast-${type}`;
    toast.innerHTML = `
      <div class="toast-header">
        <strong>${title}</strong>
        <button type="button" class="toast-close">&times;</button>
      </div>
      <div class="toast-body">${message}</div>
    `;

    toast.querySelector('.toast-close').addEventListener('click', () => {
      toast.remove();
    });

    container.appendChild(toast);

    setTimeout(() => {
      toast.classList.add('fade-out');
      setTimeout(() => toast.remove(), 300);
    }, durationMs);
  }
}

window.LMSToaster = LMSToaster;

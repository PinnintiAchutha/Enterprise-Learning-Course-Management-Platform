/**
 * Interactive Academic Calendar Scheduler Component.
 */

class AcademicCalendarScheduler {
    constructor(containerId, events) {
        this.container = document.getElementById(containerId);
        this.events = events || [];
        this.currentDate = new Date();
        this.render();
    }

    render() {
        if (!this.container) return;
        this.container.innerHTML = `
            <div class="calendar-header flex justify-between p-4">
                <button class="lms-button-primary btn-prev">Previous</button>
                <h3 class="text-lg font-bold">${this.currentDate.toLocaleString('default', { month: 'long', year: 'numeric' })}</h3>
                <button class="lms-button-primary btn-next">Next</button>
            </div>
            <div class="calendar-grid grid grid-cols-7 gap-2 p-4">
                ${['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].map(d => `<div class="font-bold text-center">${d}</div>`).join('')}
            </div>
        `;
        this.bindEvents();
    }

    bindEvents() {
        const prev = this.container.querySelector(".btn-prev");
        const next = this.container.querySelector(".btn-next");
        if (prev) prev.addEventListener("click", () => {
            this.currentDate.setMonth(this.currentDate.getMonth() - 1);
            this.render();
        });
        if (next) next.addEventListener("click", () => {
            this.currentDate.setMonth(this.currentDate.getMonth() + 1);
            this.render();
        });
    }
}

window.AcademicCalendarScheduler = AcademicCalendarScheduler;

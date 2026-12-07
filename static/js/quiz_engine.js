/**
 * Interactive Client-Side Quiz Runner with Countdown Guard and Heartbeat Auto-Save.
 */

class InteractiveQuizEngine {
    constructor(config) {
        this.attemptId = config.attemptId;
        this.durationSeconds = config.durationSeconds;
        this.remainingSeconds = config.durationSeconds;
        this.timerElement = document.getElementById(config.timerElementId);
        this.autoSaveIntervalMs = 15000;
        this.timerInterval = null;
        this.heartbeatInterval = null;
    }

    start() {
        this.updateDisplay();
        this.timerInterval = setInterval(() => this.tick(), 1000);
        this.heartbeatInterval = setInterval(() => this.sendHeartbeat(), this.autoSaveIntervalMs);
    }

    tick() {
        this.remainingSeconds--;
        this.updateDisplay();
        if (this.remainingSeconds <= 0) {
            this.handleTimeout();
        }
    }

    updateDisplay() {
        if (!this.timerElement) return;
        const mins = Math.floor(Math.max(0, this.remainingSeconds) / 60);
        const secs = Math.max(0, this.remainingSeconds) % 60;
        this.timerElement.innerText = `${String(mins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
        if (this.remainingSeconds < 300) {
            this.timerElement.classList.add("text-danger", "pulse");
        }
    }

    sendHeartbeat() {
        fetch('/api/quizzes/heartbeat', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ attempt_id: this.attemptId })
        }).catch(e => console.warn('Heartbeat error', e));
    }

    handleTimeout() {
        clearInterval(this.timerInterval);
        clearInterval(this.heartbeatInterval);
        alert("Time limit expired! Your assessment is being automatically submitted.");
        const form = document.getElementById("quiz-submission-form");
        if (form) form.submit();
    }
}

window.InteractiveQuizEngine = InteractiveQuizEngine;

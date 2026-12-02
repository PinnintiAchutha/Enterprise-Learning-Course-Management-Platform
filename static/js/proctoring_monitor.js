/**
 * Real-Time Browser Proctoring Event Telemetry Monitor.
 */

class ClientProctoringMonitor {
    constructor(sessionId) {
        this.sessionId = sessionId;
        this.blurCount = 0;
        this.bindEvents();
    }

    bindEvents() {
        window.addEventListener("blur", () => this.logEvent("window_blur", "MEDIUM"));
        document.addEventListener("visibilitychange", () => {
            if (document.hidden) {
                this.logEvent("tab_switch", "HIGH");
            }
        });
        document.addEventListener("copy", (e) => {
            e.preventDefault();
            this.logEvent("copy_paste_attempt", "LOW");
        });
        document.addEventListener("contextmenu", (e) => e.preventDefault());
    }

    logEvent(type, severity) {
        fetch('/api/proctoring/log_event', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                session_id: this.sessionId,
                anomaly_type: type,
                severity: severity,
                timestamp: new Date().toISOString()
            })
        }).catch(e => console.warn('Proctoring log failure', e));
    }
}

window.ClientProctoringMonitor = ClientProctoringMonitor;

/**
 * Client-side Assessment Proctoring Telemetry Dispatcher.
 * Monitors browser window blur, fullscreen exit, and tab changes.
 */

class ProctoringClient {
  constructor(examId, submitUrl = '/api/proctoring/log') {
    this.examId = examId;
    this.submitUrl = submitUrl;
    this.violations = [];
    this.initListeners();
  }

  initListeners() {
    window.addEventListener('blur', () => {
      this.recordViolation('TAB_SWITCH', 'Student switched browser tab or minimized window');
    });

    document.addEventListener('fullscreenchange', () => {
      if (!document.fullscreenElement) {
        this.recordViolation('FULLSCREEN_EXIT', 'Student exited forced full-screen examination mode');
      }
    });

    document.addEventListener('contextmenu', (e) => {
      e.preventDefault();
      this.recordViolation('RIGHT_CLICK', 'Context menu access blocked during exam');
    });
  }

  recordViolation(type, detail) {
    const event = {
      exam_id: this.examId,
      event_type: type,
      description: detail,
      timestamp: new Date().toISOString()
    };
    this.violations.push(event);
    console.warn(`[PROCTORING ALERT] ${type}: ${detail}`);

    // Send async telemetry ping
    fetch(this.submitUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(event)
    }).catch(err => console.error("Telemetry report failed:", err));
  }
}

window.ProctoringClient = ProctoringClient;

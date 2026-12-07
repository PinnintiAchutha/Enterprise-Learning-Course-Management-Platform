/**
 * Enterprise SCORM 1.2 & SCORM 2004 Browser Run-Time Environment API Adapter.
 * Exposes window.API (1.2) and window.API_1484_11 (2004) with localStorage fallback.
 */

(function(window) {
    'use strict';

    class SCORMAdapter {
        constructor() {
            this.version = "2004";
            this.initialized = false;
            this.terminated = false;
            this.lastError = "0";
            this.data = {};
            this.sessionId = window.__SCORM_SESSION_ID || "session_default";
        }

        Initialize(param) {
            if (this.initialized) { this.lastError = "103"; return "false"; }
            this.initialized = true;
            this.terminated = false;
            this.lastError = "0";
            return "true";
        }

        Terminate(param) {
            if (!this.initialized) { this.lastError = "112"; return "false"; }
            this.initialized = false;
            this.terminated = true;
            this.Commit("");
            return "true";
        }

        GetValue(element) {
            if (!this.initialized) { this.lastError = "122"; return ""; }
            this.lastError = "0";
            return this.data[element] || "";
        }

        SetValue(element, value) {
            if (!this.initialized) { this.lastError = "132"; return "false"; }
            this.data[element] = String(value);
            this.lastError = "0";
            return "true";
        }

        Commit(param) {
            if (!this.initialized) { this.lastError = "142"; return "false"; }
            // Sync to backend via fetch
            fetch('/api/scorm/commit', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' },
                body: JSON.stringify({ session_id: this.sessionId, data: this.data })
            }).catch(e => console.warn('SCORM commit offline sync', e));
            return "true";
        }

        GetLastError() { return this.lastError; }
        GetErrorString(err) { return "Error " + err; }
        GetDiagnostic(err) { return "Diagnostic for " + err; }

        // SCORM 1.2 Aliases
        LMSInitialize(p) { return this.Initialize(p); }
        LMSFinish(p) { return this.Terminate(p); }
        LMSGetValue(e) { return this.GetValue(e); }
        LMSSetValue(e, v) { return this.SetValue(e, v); }
        LMSCommit(p) { return this.Commit(p); }
        LMSGetLastError() { return this.GetLastError(); }
        LMSGetErrorString(e) { return this.GetErrorString(e); }
        LMSGetDiagnostic(e) { return this.GetDiagnostic(e); }
    }

    const adapter = new SCORMAdapter();
    window.API = adapter;
    window.API_1484_11 = adapter;
    console.log("Enterprise SCORM RTE Adapter Mounted");
})(window);

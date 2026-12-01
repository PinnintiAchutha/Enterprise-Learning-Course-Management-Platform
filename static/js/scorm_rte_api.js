/**
 * Enterprise SCORM 1.2 & SCORM 2004 4th Edition Browser Runtime API (RTE).
 * Implements window.API (1.2) and window.API_1484_11 (2004) interfaces.
 */

(function(window) {
  'use strict';

  class SCORM2004API {
    constructor() {
      this.isInitialized = false;
      this.lastError = "0";
      this.cmiData = {
        "cmi._version": "1.0",
        "cmi.completion_status": "incomplete",
        "cmi.success_status": "unknown",
        "cmi.score.scaled": "0.0",
        "cmi.score.raw": "0",
        "cmi.location": "",
        "cmi.suspend_data": ""
      };
    }

    Initialize(param) {
      this.isInitialized = true;
      this.lastError = "0";
      console.log("[SCORM 2004] Initialize called.");
      return "true";
    }

    Terminate(param) {
      if (!this.isInitialized) {
        this.lastError = "301";
        return "false";
      }
      this.isInitialized = false;
      console.log("[SCORM 2004] Terminate called.");
      return "true";
    }

    GetValue(element) {
      if (!this.isInitialized) {
        this.lastError = "301";
        return "";
      }
      this.lastError = "0";
      return this.cmiData[element] !== undefined ? this.cmiData[element] : "";
    }

    SetValue(element, value) {
      if (!this.isInitialized) {
        this.lastError = "301";
        return "false";
      }
      this.cmiData[element] = String(value);
      this.lastError = "0";
      console.log(`[SCORM 2004] SetValue: ${element} = ${value}`);
      return "true";
    }

    Commit(param) {
      if (!this.isInitialized) {
        this.lastError = "301";
        return "false";
      }
      // Send async state sync to LMS backend
      fetch('/api/scorm/sync', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(this.cmiData)
      }).catch(err => console.error("SCORM sync error:", err));
      return "true";
    }

    GetLastError() {
      return this.lastError;
    }

    GetErrorString(errorCode) {
      const errors = {
        "0": "No error",
        "101": "General exception",
        "201": "Invalid argument",
        "301": "Not initialized",
        "403": "Element is read only"
      };
      return errors[errorCode] || "Unknown error";
    }

    GetDiagnostic(errorCode) {
      return this.GetErrorString(errorCode);
    }
  }

  // Bind to standard window object
  window.API_1484_11 = new SCORM2004API();
  window.API = {
    LMSInitialize: (p) => window.API_1484_11.Initialize(p),
    LMSFinish: (p) => window.API_1484_11.Terminate(p),
    LMSGetValue: (e) => window.API_1484_11.GetValue(e),
    LMSSetValue: (e, v) => window.API_1484_11.SetValue(e, v),
    LMSCommit: (p) => window.API_1484_11.Commit(p),
    LMSGetLastError: () => window.API_1484_11.GetLastError(),
    LMSGetErrorString: (c) => window.API_1484_11.GetErrorString(c),
    LMSGetDiagnostic: (c) => window.API_1484_11.GetDiagnostic(c),
  };

  console.log("Enterprise SCORM RTE Ready (SCORM 1.2 & SCORM 2004).");
})(window);

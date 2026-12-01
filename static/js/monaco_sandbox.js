/**
 * Interactive In-Browser Code IDE Sandbox Controller.
 * Manages syntax highlighting, execution test runs, and output console.
 */

class InteractiveCodeRunner {
  constructor(editorContainerId, consoleOutputId) {
    this.container = document.getElementById(editorContainerId);
    this.console = document.getElementById(consoleOutputId);
    this.activeLanguage = 'python';
  }

  executeCode(sourceCode) {
    if (this.console) {
      this.console.innerHTML = '<span class="status-running">⚡ Executing sandboxed test runner...</span>';
    }

    return fetch('/api/code/run', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        code: sourceCode,
        language: this.activeLanguage
      })
    })
    .then(res => res.json())
    .then(data => {
      if (this.console) {
        if (data.status === 'SUCCESS') {
          this.console.innerHTML = `<pre class="text-success">${data.stdout || 'Execution finished (no output).'}</pre>`;
        } else {
          this.console.innerHTML = `<pre class="text-danger">${data.stderr || data.error || 'Execution error.'}</pre>`;
        }
      }
      return data;
    })
    .catch(err => {
      if (this.console) {
        this.console.innerHTML = `<pre class="text-danger">Failed to communicate with execution sandbox: ${err}</pre>`;
      }
    });
  }
}

window.InteractiveCodeRunner = InteractiveCodeRunner;

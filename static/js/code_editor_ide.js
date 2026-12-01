/**
 * In-Browser Code Editor IDE with Syntax Highlighting and Subprocess Runner.
 */

class InBrowserIDE {
    constructor(config) {
        this.containerId = config.containerId;
        this.language = config.language || "python";
        this.runButtonId = config.runButtonId;
        this.outputElementId = config.outputElementId;
        this.init();
    }

    init() {
        const btn = document.getElementById(this.runButtonId);
        if (btn) {
            btn.addEventListener("click", () => this.runCode());
        }
    }

    runCode() {
        const out = document.getElementById(this.outputElementId);
        const editor = document.getElementById(this.containerId);
        if (!editor || !out) return;

        out.innerText = "Executing in secure sandbox...";
        const code = editor.value || editor.innerText;

        fetch('/api/code_runner/execute', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({ code: code, language: this.language })
        })
        .then(r => r.json())
        .then(data => {
            if (data.status === "SUCCESS") {
                out.innerText = data.stdout || "[Program executed with no output]";
                out.classList.remove("text-danger");
            } else {
                out.innerText = `Error (${data.status}):
${data.stderr}`;
                out.classList.add("text-danger");
            }
        })
        .catch(e => {
            out.innerText = "Network execution error: " + e;
        });
    }
}

window.InBrowserIDE = InBrowserIDE;

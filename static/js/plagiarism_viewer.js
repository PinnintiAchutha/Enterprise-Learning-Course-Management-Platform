/**
 * Interactive Side-by-Side Plagiarism Diff Viewer Component.
 */

class PlagiarismReportViewer {
    constructor(containerId, matchData) {
        this.container = document.getElementById(containerId);
        this.matchData = matchData || [];
        this.render();
    }

    render() {
        if (!this.container) return;
        this.container.innerHTML = `
            <div class="grid grid-cols-2 gap-4 p-4 border rounded">
                <div class="doc-panel-left bg-slate-50 p-4 border-r">
                    <h4 class="font-bold text-sm text-slate-700">Submission Document A</h4>
                    <pre class="text-xs font-mono p-2 overflow-auto" id="doc-a-content"></pre>
                </div>
                <div class="doc-panel-right bg-slate-50 p-4">
                    <h4 class="font-bold text-sm text-slate-700">Matched Source B</h4>
                    <pre class="text-xs font-mono p-2 overflow-auto" id="doc-b-content"></pre>
                </div>
            </div>
        `;
    }
}

window.PlagiarismReportViewer = PlagiarismReportViewer;

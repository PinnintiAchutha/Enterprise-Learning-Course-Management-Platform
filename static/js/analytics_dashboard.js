/**
 * Interactive SVG/Canvas Academic Analytics Visualizer.
 */

class AnalyticsDashboardRenderer {
    static renderBarChart(canvasId, labels, dataPoints, chartLabel) {
        const canvas = document.getElementById(canvasId);
        if (!canvas) return;
        const ctx = canvas.getContext("2d");
        ctx.clearRect(0, 0, canvas.width, canvas.height);

        const padding = 40;
        const maxVal = Math.max(...dataPoints, 10);
        const barWidth = (canvas.width - padding * 2) / labels.length - 10;

        ctx.fillStyle = "#1E3A8A";
        for (let i = 0; i < dataPoints.length; i++) {
            const x = padding + i * (barWidth + 10);
            const barHeight = (dataPoints[i] / maxVal) * (canvas.height - padding * 2);
            const y = canvas.height - padding - barHeight;

            ctx.fillRect(x, y, barWidth, barHeight);

            // Labels
            ctx.fillStyle = "#475569";
            ctx.font = "11px Inter, sans-serif";
            ctx.fillText(labels[i], x + 2, canvas.height - padding + 15);
            ctx.fillStyle = "#1E3A8A";
        }
    }
}

window.AnalyticsDashboardRenderer = AnalyticsDashboardRenderer;

/**
 * Lightweight Zero-Dependency HTML5 Canvas Visualization Library.
 * Renders line charts, bar graphs, donut charts, and student mastery gauges.
 */

class LMSChartEngine {
  static drawDonutChart(canvasId, value, maxValue = 100, color = "#6366f1") {
    const canvas = document.getElementById(canvasId);
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    const w = canvas.width;
    const h = canvas.height;
    const centerX = w / 2;
    const centerY = h / 2;
    const radius = Math.min(w, h) / 2 - 10;

    ctx.clearRect(0, 0, w, h);

    // Background track
    ctx.beginPath();
    ctx.arc(centerX, centerY, radius, 0, 2 * Math.PI);
    ctx.strokeStyle = "rgba(255, 255, 255, 0.1)";
    ctx.lineWidth = 12;
    ctx.stroke();

    // Progress arc
    const pct = Math.max(0, Math.min(1, value / maxValue));
    const startAngle = -0.5 * Math.PI;
    const endAngle = startAngle + (2 * Math.PI * pct);

    ctx.beginPath();
    ctx.arc(centerX, centerY, radius, startAngle, endAngle);
    ctx.strokeStyle = color;
    ctx.lineWidth = 12;
    ctx.lineCap = "round";
    ctx.stroke();

    // Center text
    ctx.font = "bold 18px Inter, sans-serif";
    ctx.fillStyle = "#ffffff";
    ctx.textAlign = "center";
    ctx.textBaseline = "middle";
    ctx.fillText(`${Math.round(pct * 100)}%`, centerX, centerY);
  }

  static drawBarChart(canvasId, labels, data, barColor = "#3b82f6") {
    const canvas = document.getElementById(canvasId);
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    const w = canvas.width;
    const h = canvas.height;
    const padding = 30;

    ctx.clearRect(0, 0, w, h);
    const maxVal = Math.max(...data, 10);
    const barWidth = (w - (padding * 2)) / data.length - 10;

    data.forEach((val, i) => {
      const barH = (val / maxVal) * (h - padding * 2);
      const x = padding + (i * (barWidth + 10));
      const y = h - padding - barH;

      ctx.fillStyle = barColor;
      ctx.fillRect(x, y, barWidth, barH);

      // Draw label
      ctx.fillStyle = "#94a3b8";
      ctx.font = "11px Inter, sans-serif";
      ctx.textAlign = "center";
      ctx.fillText(labels[i] || "", x + (barWidth / 2), h - 10);
    });
  }
}

window.LMSChartEngine = LMSChartEngine;

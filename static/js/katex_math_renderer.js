/**
 * Client-side LaTeX / KaTeX Formula Formatting and Realtime Equation Renderer.
 */

class LMSMathRenderer {
  static renderEquations(containerElement) {
    if (!containerElement) return;
    const mathBlocks = containerElement.querySelectorAll('.math-tex');
    mathBlocks.forEach(block => {
      const tex = block.getAttribute('data-tex') || block.textContent;
      try {
        if (window.katex) {
          window.katex.render(tex, block, { throwOnError: false });
        }
      } catch (err) {
        console.warn("Math rendering failed:", err);
      }
    });
  }
}

window.LMSMathRenderer = LMSMathRenderer;

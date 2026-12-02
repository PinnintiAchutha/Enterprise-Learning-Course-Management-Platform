/**
 * Interactive Analytic Rubric Matrix Grading UI.
 */

class InteractiveRubricGrader {
    constructor(tableId, totalScoreId) {
        this.table = document.getElementById(tableId);
        this.totalScoreDisplay = document.getElementById(totalScoreId);
        this.selectedLevels = {};
        this.init();
    }

    init() {
        if (!this.table) return;
        const cells = this.table.querySelectorAll(".rubric-level-cell");
        cells.forEach(cell => {
            cell.addEventListener("click", () => {
                const critId = cell.dataset.criterionId;
                const levelId = cell.dataset.levelId;
                const pts = parseFloat(cell.dataset.points || 0);

                // Clear active in row
                const row = cell.closest("tr");
                row.querySelectorAll(".rubric-level-cell").forEach(c => c.classList.remove("selected-level"));
                cell.classList.add("selected-level");

                this.selectedLevels[critId] = { levelId: levelId, points: pts };
                this.updateTotal();
            });
        });
    }

    updateTotal() {
        let total = 0;
        for (const k in this.selectedLevels) {
            total += this.selectedLevels[k].points;
        }
        if (this.totalScoreDisplay) {
            this.totalScoreDisplay.innerText = total.toFixed(1);
        }
    }
}

window.InteractiveRubricGrader = InteractiveRubricGrader;

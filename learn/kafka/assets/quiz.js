// Reusable retrieval quiz.
// Markup:
//   <div class="quiz" data-answer="2" data-explain="Why the answer is right.">
//     <p class="q">Question</p>
//     <button>Option 0</button> <button>Option 1</button> ...
//   </div>
//   <p class="quiz-score"></p>   (optional, one per page)
// data-answer is the zero-based index of the correct button.
// First click counts for the score; the learner can keep clicking to explore.
(function () {
  const quizzes = document.querySelectorAll(".quiz");
  const scoreEl = document.querySelector(".quiz-score");
  let answered = 0, correct = 0;

  function updateScore() {
    if (scoreEl) scoreEl.textContent = `${correct} / ${answered} correct on first try (${quizzes.length} questions)`;
  }

  quizzes.forEach((quiz) => {
    const answer = Number(quiz.dataset.answer);
    const buttons = quiz.querySelectorAll("button");
    const feedback = document.createElement("p");
    feedback.className = "feedback";
    quiz.appendChild(feedback);
    let first = true;

    buttons.forEach((btn, i) => {
      btn.addEventListener("click", () => {
        const ok = i === answer;
        btn.classList.add(ok ? "correct" : "wrong");
        btn.disabled = true;
        if (first) {
          answered++;
          if (ok) correct++;
          first = false;
          updateScore();
        }
        feedback.textContent = (ok ? "Correct. " : "Not quite — try again. ") + (ok ? quiz.dataset.explain || "" : "");
        feedback.classList.add("show");
        if (ok) buttons.forEach((b) => (b.disabled = true));
      });
    });
  });
  updateScore();
})();

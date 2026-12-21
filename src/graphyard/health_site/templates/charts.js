for (const plot of document.querySelectorAll(".plot")) {
  const values = [...plot.querySelectorAll("[data-label]")];
  const output = plot.querySelector("output");
  let active = -1;
  function show(index) {
    values[active]?.classList.remove("active");
    active = index;
    values[index]?.classList.add("active");
    output.textContent = values[index]?.dataset.label || "";
    if (!output.textContent) return;
    // Follow the point, but stay inside the plot.
    const value = values[index], bar = value.tagName === "rect";
    const x = bar ? value.x.baseVal.value + value.width.baseVal.value / 2 : value.cx.baseVal.value;
    const room = plot.clientWidth - output.offsetWidth;
    output.style.left = `${Math.max(0, Math.min(room, x - output.offsetWidth / 2))}px`;
  }
  function point(event) {
    const bounds = plot.getBoundingClientRect();
    const x = event.clientX - bounds.left, y = event.clientY - bounds.top;
    let nearest = 0, distance = Infinity;
    values.forEach((value, i) => {
      const bar = value.tagName === "rect";
      const dx = (bar ? value.x.baseVal.value + value.width.baseVal.value / 2 : value.cx.baseVal.value) - x;
      const dy = bar ? 0 : value.cy.baseVal.value - y;
      const d = dx * dx + dy * dy;
      if (d < distance) { nearest = i; distance = d; }
    });
    show(nearest);
  }
  plot.addEventListener("pointermove", point);
  plot.addEventListener("pointerdown", point);
  plot.addEventListener("pointerleave", event => { if (event.pointerType === "mouse") show(-1); });
  plot.addEventListener("blur", () => show(-1));
  plot.addEventListener("keydown", event => {
    if (event.key === "Escape") show(-1);
    if (!["ArrowLeft", "ArrowRight"].includes(event.key)) return;
    event.preventDefault();
    show(Math.min(values.length - 1, Math.max(0, active + (event.key === "ArrowRight" ? 1 : -1))));
  });
}

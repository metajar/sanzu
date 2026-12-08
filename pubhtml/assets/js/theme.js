/* Runs in <head> before paint: marks JS as available and applies a saved theme choice. */
(function () {
  var root = document.documentElement;
  root.classList.add("js");
  try {
    var t = localStorage.getItem("sanzu-theme");
    if (t === "light" || t === "dark") root.setAttribute("data-theme", t);
  } catch (e) { /* storage blocked: follow the system theme */ }
})();

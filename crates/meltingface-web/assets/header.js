const headerMenus = document.querySelectorAll(".site-head .head-menu");

if (headerMenus.length) {
  function dismissOutside(event) {
    for (const menu of headerMenus) {
      if (menu.open && !menu.contains(event.target)) menu.open = false;
    }
  }

  document.addEventListener("click", dismissOutside);
  document.addEventListener("focusin", dismissOutside);
  document.addEventListener("keydown", (event) => {
    if (event.key !== "Escape" || event.defaultPrevented) return;
    for (const menu of headerMenus) {
      if (!menu.open) continue;
      const hadFocus = menu.contains(document.activeElement);
      menu.open = false;
      if (hadFocus) {
        menu.querySelector("summary").focus();
        event.preventDefault();
      }
    }
  });
}

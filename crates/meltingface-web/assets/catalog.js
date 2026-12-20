// Keep the native disclosure usable without JavaScript. On narrow screens,
// start with the results visible rather than a screen full of filters.
const catalogDrawer = document.querySelector(".catalog-filter-drawer");
if (catalogDrawer) {
  const narrowCatalog = window.matchMedia("(max-width: 860px)");
  catalogDrawer.open = !narrowCatalog.matches;
  narrowCatalog.addEventListener("change", (event) => {
    // Do not hide a filter while the user is interacting with it.
    if (!catalogDrawer.contains(document.activeElement)) {
      catalogDrawer.open = !event.matches;
    }
  });
}

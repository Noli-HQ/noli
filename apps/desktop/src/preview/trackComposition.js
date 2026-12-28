(() => {
  const finish = () => {
    globalThis.__noliPreviewComposition?.resolve();
    delete globalThis.__noliPreviewComposition;
  };
  document.addEventListener(
    "compositionstart",
    () => {
      finish();
      globalThis.__noliPreviewComposition = Promise.withResolvers();
    },
    true,
  );
  document.addEventListener("compositionend", finish, true);
  document.addEventListener("blur", finish, true);
})();

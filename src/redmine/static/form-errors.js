// Watch only form alerts, not live hints that change while the user is typing.
for (const alert of document.querySelectorAll('dialog form [role="alert"]')) {
  const observer = new MutationObserver(() => {
    if (alert.textContent.trim() && alert.closest("dialog[open]") && alert.getClientRects().length) {
      alert.scrollIntoView({block: "center", inline: "nearest"});
    }
  });
  observer.observe(alert, {childList: true, characterData: true, subtree: true});
}

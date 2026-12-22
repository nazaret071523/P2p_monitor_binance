/* VenbotQuants PWA install helper — Android prompt + iOS Add to Home Screen guidance. */
(function () {
  'use strict';
  let deferredPrompt = null;

  const byId = (id) => document.getElementById(id);
  const isIOS = () => /iphone|ipad|ipod/i.test(navigator.userAgent || '') ||
    (navigator.platform === 'MacIntel' && Number(navigator.maxTouchPoints || 0) > 1);
  const isStandalone = () => Boolean(
    (window.matchMedia && window.matchMedia('(display-mode: standalone)').matches) ||
    navigator.standalone === true
  );

  function showOnly(sectionId) {
    ['pwa-install-android', 'pwa-install-ios', 'pwa-install-other', 'pwa-install-done']
      .forEach((id) => {
        const node = byId(id);
        if (node) node.classList.toggle('hidden', id !== sectionId);
      });
  }

  function syncInstallDialog() {
    const installNow = byId('pwa-install-now');
    const androidHelp = byId('pwa-install-android-help');
    if (isStandalone()) {
      showOnly('pwa-install-done');
      return;
    }
    if (isIOS()) {
      showOnly('pwa-install-ios');
      return;
    }
    if (/android/i.test(navigator.userAgent || '')) {
      showOnly('pwa-install-android');
      if (installNow) installNow.classList.toggle('hidden', !deferredPrompt);
      if (androidHelp) androidHelp.classList.toggle('hidden', Boolean(deferredPrompt));
      return;
    }
    showOnly('pwa-install-other');
  }

  window.openVenbotInstall = function () {
    const modal = byId('pwaInstallModal');
    if (!modal) return;
    syncInstallDialog();
    modal.classList.remove('hidden');
    document.body.classList.add('overflow-hidden');
  };

  window.closeVenbotInstall = function () {
    const modal = byId('pwaInstallModal');
    if (modal) modal.classList.add('hidden');
    document.body.classList.remove('overflow-hidden');
  };

  window.installVenbotNow = async function () {
    if (!deferredPrompt) {
      syncInstallDialog();
      return;
    }
    const promptEvent = deferredPrompt;
    deferredPrompt = null;
    try {
      await promptEvent.prompt();
      const result = await promptEvent.userChoice;
      if (result && result.outcome === 'accepted') {
        showOnly('pwa-install-done');
      } else {
        syncInstallDialog();
      }
    } catch (error) {
      console.warn('Venbot PWA: no se pudo abrir el diálogo de instalación', error);
      syncInstallDialog();
    }
  };

  window.addEventListener('beforeinstallprompt', (event) => {
    event.preventDefault();
    deferredPrompt = event;
    const installNow = byId('pwa-install-now');
    const androidHelp = byId('pwa-install-android-help');
    if (installNow) installNow.classList.remove('hidden');
    if (androidHelp) androidHelp.classList.add('hidden');
  });

  window.addEventListener('appinstalled', () => {
    deferredPrompt = null;
    if (byId('pwaInstallModal') && !byId('pwaInstallModal').classList.contains('hidden')) {
      showOnly('pwa-install-done');
    }
  });

  window.addEventListener('pageshow', () => {
    if (byId('pwaInstallModal') && !byId('pwaInstallModal').classList.contains('hidden')) syncInstallDialog();
  });
})();

import {byId, request, setText} from './http.js';

const form = byId('policy');
let expected;
let editing = false;
let saving = false;
form.addEventListener('input', () => { editing = true; });

export function showProfile(edition, canRestore) {
  const profile = edition.profile;
  if (!editing) {
    expected = edition.revision;
    form.elements.mode.value = profile.mode;
    form.elements.inflight.value = profile.max_inflight;
    form.elements.samples.value = profile.max_samples;
  }
  byId('restore').disabled = !canRestore || saving;
}

export function attachOperations(refresh) {
  async function change(action, data) {
    if (!expected || saving) return;
    saving = true;
    const buttons = [...form.querySelectorAll('button')];
    const restoreDisabled = byId('restore').disabled;
    buttons.forEach(button => { button.disabled = true; });
    try {
      const result = await request(action, {expected, ...data});
      setText('policy-note', `当前生效代次 ${result.revision}`);
    } catch (error) {
      setText('policy-note', error.message);
    } finally {
      editing = false;
      saving = false;
      buttons[0].disabled = false;
      byId('restore').disabled = restoreDisabled;
      await refresh();
    }
  }
  form.addEventListener('submit', event => {
    event.preventDefault();
    change('/publish', {profile: {mode: form.elements.mode.value,
      max_inflight: form.elements.inflight.valueAsNumber, max_samples: form.elements.samples.valueAsNumber}});
  });
  byId('restore').addEventListener('click', () => change('/restore', {}));
}

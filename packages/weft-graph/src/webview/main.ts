// Webview entry. Svelte 5 mounts here, reads messages from the
// extension host, and forwards mutation intents back.

import './app.css';
import { mount } from 'svelte';
import { Toaster } from 'svelte-sonner';
import App from './App.svelte';

const target = document.getElementById('app');
if (!target) throw new Error('missing #app root in webview html');

mount(App, { target });
// Mounted once next to the editor: without a mounted Toaster every
// `toast.*` call in the editor is a silent no-op.
mount(Toaster, { target, props: { position: 'top-right', duration: 4000, closeButton: true, richColors: true } });

/* Firebase room transport for Gahanu Pirimi Mal Palathuru.
   Offers the same room API the game already uses: join(code) with on, onPeers, emit, presence and leave.
   If Firebase is not loaded, this file does nothing and the game falls back to its built-in room. */
(function () {
  const FB_CONFIG = {
    apiKey: "AIzaSyCqSh_fqLBgBrG321YqP6RgD5xNQAkbiWY",
    authDomain: "ghanupirimi.firebaseapp.com",
    databaseURL: "https://ghanupirimi-default-rtdb.asia-southeast1.firebasedatabase.app",
    projectId: "ghanupirimi",
    storageBucket: "ghanupirimi.firebasestorage.app",
    messagingSenderId: "36889381597",
    appId: "1:36889381597:web:15a630389e93d8156a6934"
  };

  if (!window.firebase || !firebase.database) return;
  try {
    if (!firebase.apps.length) firebase.initializeApp(FB_CONFIG);
  } catch (e) { return; }

  const db = firebase.database();
  const clone = o => JSON.parse(JSON.stringify(o));

  // Firebase drops empty objects and arrays, so put the defaults back before the game reads the state
  const DEF = { votes: {}, ov: {}, firstFill: {}, fills: {}, done: {}, scores: {}, names: {}, avs: {}, kicked: {} };
  function normState(v) {
    const s = clone(v);
    Object.keys(DEF).forEach(k => { if (s[k] == null) s[k] = clone(DEF[k]); });
    if (s.results && !Array.isArray(s.results.rows)) s.results.rows = Object.values(s.results.rows || {});
    return s;
  }

  function join(code) {
    const base = db.ref('rooms/' + code);
    const handlers = {};
    const peerFns = [];
    const keep = [];          // every Firebase reference we listen on, so leave() can detach them
    let myRef = null;

    async function attach() {
      // Only take events sent after we joined. Use Firebase's server clock, so skewed phones do not drop events.
      let offset = 0;
      try { offset = (await db.ref('.info/serverTimeOffset').once('value')).val() || 0; } catch (e) {}
      const since = Date.now() + offset - 1500;

      const evRef = base.child('events').orderByChild('at').startAt(since);
      keep.push(evRef);
      evRef.on('child_added', s => {
        const e = s.val();
        if (e && handlers[e.t]) handlers[e.t].forEach(f => f(e.d));
      });

      const stRef = base.child('state');
      keep.push(stRef);
      stRef.on('value', s => {
        const v = s.val();
        if (v && handlers.state) handlers.state.forEach(f => f(normState(v)));
      });

      const pRef = base.child('peers');
      keep.push(pRef);
      pRef.on('value', s => {
        const list = Object.values(s.val() || {});
        peerFns.forEach(f => f(list));
      });
    }

    attach();

    return {
      on(topic, fn) { (handlers[topic] = handlers[topic] || []).push(fn); },
      onPeers(fn) { peerFns.push(fn); },
      emit(topic, d) {
        if (topic === 'state') base.child('state').set(d);
        else base.child('events').push({ t: topic, d: d, at: firebase.database.ServerValue.TIMESTAMP });
      },
      presence(p) {
        myRef = base.child('peers').child(p.id);
        myRef.onDisconnect().remove();
        myRef.set(p);
      },
      leave() {
        keep.forEach(r => r.off());
        keep.length = 0;
        if (myRef) { myRef.onDisconnect().cancel(); myRef.remove(); myRef = null; }
      }
    };
  }

  window.fbRoomNS = { join: code => join(String(code).toUpperCase()) };
})();

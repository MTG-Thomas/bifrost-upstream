// Local Cloudflare REST stand-in. The uploaded Workers run in real workerd.
import assert from 'node:assert/strict';
import {execFileSync} from 'node:child_process';
import {randomBytes, randomUUID} from 'node:crypto';
import {readFileSync, writeFileSync} from 'node:fs';
import {createServer, request} from 'node:http';
import {createServer as tlsServer} from 'node:https';
import {createRequire} from 'node:module';
import {BlockList, createConnection, isIPv4} from 'node:net';
import {dirname, join} from 'node:path';
import {buffer} from 'node:stream/consumers';
import {fileURLToPath} from 'node:url';
import {faultDirectory, faultMarker, guestInitFaults, hostedCapabilityMarker, hostedCapabilityModes, listenFaultDocker}
  from './local-guest-fault.mjs';
import {relayHeaders} from './relay-http.mjs';
import {useOfflineWorkerd, verifyOfflinePyodide} from './offline-pyodide.mjs';

const config = JSON.parse(readFileSync(process.argv[2], 'utf8'));
const relayOnly = process.argv[3] === '--hosted-ingress-relay';
const cache = relayOnly ? null : await verifyOfflinePyodide(process.env.REHEARSAL_PYODIDE_CACHE_DIR);
const dependencies = config.containers
  ? '../../../../deploy/capacity/cloudflare/registry-toolchain/package.json'
  : '../tenant-workers/package.json';
const require = createRequire(new URL(dependencies, import.meta.url));
const runtimeRequire = config.containers ? require : createRequire(require.resolve('wrangler'));
if (cache) useOfflineWorkerd(runtimeRequire('workerd').default, cache);
const {Miniflare} = runtimeRequire('miniflare');
const {WebSocket, WebSocketServer} = require('ws');
if (relayOnly) {
  assert.match(config.relayToken ?? '', /^[0-9a-f]{64}$/);
  assert.ok(Number.isInteger(config.relayPort) && config.relayPort > 1023 && config.relayPort < 65536);
}
const initialTunnelVersion = config.initialTunnelConfig === 'default_404' ? 1 : 0;
const account = 'a'.repeat(32);
const zone = 'b'.repeat(32);
const management = relayOnly ? config.relayToken : 'local-rehearsal-management-token';
const workers = new Map();
const runtimes = new Map();
const applications = new Map();
const images = new Map();
const preparationReads = new Map();
let preparationMode = 'ready';
let guestFatalMode = 'off';
let destroyExit137 = false;
let startFault = 'off';
const qualificationStarts = new Set();
const hostedCapabilityHellos = new Set();
let faultDocker = null;
const faultSource = fileURLToPath(new URL('./combined-guest-site', import.meta.url));
const droppedBootstraps = new Set();
const foreignImages = new Set();
const unattachedNamespaces = [];
const placements = new Map();
const sockets = new Map();
const sdkCalls = new Map();
const entered = new Set();
const heldQueries = new Map();
const executionByRoute = new Map();
let connectionSequence = 0;
const transport = new WebSocketServer({noServer: true});
const witnessHeaders = ['x-bifrost-worker-ingress', 'x-bifrost-ingress-probe'];
transport.on('headers', (headers, req) => {
  for (const name of witnessHeaders) {
    const value = req.ingressWitness?.[name];
    if (typeof value === 'string') headers.push(name + ': ' + value);
  }
});
const observations = [];
let tunnel;
let dns;
const projectAddresses = new BlockList();
const [networkAddress, prefix] = config.subnet.split('/');
projectAddresses.addSubnet(networkAddress, Number(prefix), 'ipv4');
let ingressHost;
let lagNamespace;

function event(kind, details = {}) {
  if (kind === 'dispatch' || kind === 'result' || kind === 'ack') {
    observations.push({kind, ...details, observedMs: Date.now()});
  } else {
    observations.push({kind, ...details});
  }
}

async function fenceRawTcp(worker) {
  assert.match(worker, /^[0-9a-f-]{36}$/);
  const connection = createConnection(join(dirname(config.ready), 'raw-tcp.sock'));
  connection.end(worker + '\n');
  assert.equal((await buffer(connection)).toString(), 'ready\n');
}

function controlFrame(message) {
  try {
    return JSON.parse(message) ?? {};
  } catch {
    // The ingress owns protocol validation. A malformed client frame must
    // never terminate the shared relay or expose its contents in trial logs.
    return {};
  }
}

function module(contents) {
  return {type: 'esm', contents};
}

function binding(input, worker) {
  const {type, text, class_name, script_name, service} = input;
  const spec = {
    plain_text: () => ({type: 'text', value: text}),
    secret_text: () => ({type: 'text', value: text}),
    durable_object_namespace: () => ({type: 'durable-object', worker: script_name ?? worker, exportName: class_name}),
    worker_loader: () => ({type: 'worker-loader'}),
    service: () => ({type: 'worker', worker: service}),
  };
  assert.ok(spec[type], 'Unexpected uploaded binding type');
  return spec[type]();
}

function outboundRelay(origin) {
  return {config: {name: 'relay', compatibilityDate: '2026-10-30',
    manifest: {mainModule: 'relay.mjs', modules: {'relay.mjs': module(`
      export default {fetch(request) {
        const url = new URL(request.url);
        if (url.origin !== ${JSON.stringify(origin)}) return new Response('Local fixture only', {status: 403});
        const next = new Request('http://127.0.0.1:${relay.address().port}' + url.pathname + url.search, request);
        next.headers.set('x-rehearsal-host', url.host);
        return fetch(next);
      }};
    `)}}}};
}

function workerConfig({name, meta, modules}) {
  return {
    dev: {outboundService: {type: 'worker', worker: 'relay'}},
    config: {
      name, compatibilityDate: meta.compatibility_date, compatibilityFlags: meta.compatibility_flags,
      exports: meta.exports, manifest: {mainModule: meta.main_module, modules},
      env: Object.fromEntries(meta.bindings.map((value) => [value.name, binding(value, name)])),
    },
  };
}

function containerRuntime(item) {
  const socketPath = item.guestFatalMode !== 'off' || startFault === 'late-first'
    ? 'unix://' + faultDocker.address() : 'unix:///run/docker.sock';
  assert.ok(config.containers);
  for (const [name, id] of [['image', 'imageId'], ['proxy', 'proxyId']]) {
    assert.equal(execFileSync('docker', ['image', 'inspect', '--format', '{{.Id}}', config.containers[name]],
      {encoding: 'utf8'}).trim(), config.containers[id]);
  }
  const {config: worker, dev} = workerConfig(item);
  const image = worker.env.CONTAINERS_PREPARED_IMAGE.value;
  const uploaded = item.meta.containers.find(({class_name}) => class_name === 'ContainerLauncher');
  assert.deepEqual(uploaded?.images, {'bifrost-linux': image});
  assert.equal(image.split('@')[1], config.containers.digest);
  // Replace only the local scheduler boundary. The uploaded module digest
  // and production pin stay intact; Docker runs the inspected local image.
  worker.exports = {...worker.exports, ContainerLauncher: {
    type: 'durable-object', storage: 'sqlite', container: {images: [{name: 'bifrost-linux', image: config.containers.image}]},
  }};
  const contents = item.modules[item.meta.main_module].contents;
  const boundary = 'return new ContainerInstanceLifecycle(this.ctx, registry, {';
  assert.equal(contents.split(boundary).length, 2);
  const local = contents.replace(boundary, `
        const native = this.ctx.container;
        const ctx = {
            id: this.ctx.id, storage: this.ctx.storage, blockConcurrencyWhile: this.ctx.blockConcurrencyWhile.bind(this.ctx),
            container: {
                get running() { return native.running; },
                images: {"bifrost-linux": this.env.CONTAINERS_PREPARED_IMAGE},
                start: async ({image, ...options}) => {
                    if (image !== this.env.CONTAINERS_PREPARED_IMAGE || options.enableInternet !== false) {
                        throw new Error("Unpinned local Docker start");
                    }
                    if (localStartFault === "missing") return;
                    if (localStartFault === "late-first") {
                        await this.ctx.storage.put("rehearsal-late-start", options);
                        return;
                    }
                    if (localStartFault === "rejected") {
                        throw new DOMException("rehearsal-secret-in-native-exception", "TimeoutError");
                    }
                    await native.start({...options, image: native.images["bifrost-linux"],
                        env: {...options.env, ...${JSON.stringify(item.destroyExit137
                          ? {REHEARSAL_HOLD_GUEST_AFTER_WORK: '1'} : {})}, ...${JSON.stringify(item.guestFatalMode === 'off' ? {}
                          : guestInitFaults.includes(item.guestFatalMode) || hostedCapabilityModes.includes(item.guestFatalMode)
                            ? {REHEARSAL_GUEST_INIT_FAULT: item.guestFatalMode} : {
                            REHEARSAL_FAIL_GUEST_AFTER_HELLO: item.guestFatalMode === 'reconnect' ? '2' : '1',
                        })}}});
                },
                destroy: native.destroy.bind(native),
                interceptOutboundHttps: native.interceptOutboundHttps.bind(native),
                setInactivityTimeout: native.setInactivityTimeout.bind(native),
            },
        };
        return new ContainerInstanceLifecycle(ctx, registry, {
  `);
  const withStartFault = local
    .replace('lifecycle(uid) {', 'lifecycle(uid, localStartFault) {')
    .replace('async start(pin, controlKey, nonce = null) {', 'async start(pin, controlKey, nonce = null, localStartFault = null) {')
    .replace('const lifecycle = this.lifecycle(pin.uid);', 'const lifecycle = this.lifecycle(pin.uid, localStartFault);')
    .replace('const started = await actor().start(pin, controlKey, nonce);',
      'const started = await actor().start(pin, controlKey, nonce, request.headers.get("x-rehearsal-local-start"));')
    .replace('export class ContainerLauncher extends DurableObject {', `export class ContainerLauncher extends DurableObject {
        async materializeLate() {
            const options = await this.ctx.storage.get("rehearsal-late-start");
            if (!options) return false;
            const ticket = await this.ctx.storage.get("start-ticket");
            if (!ticket?.destroyed || Date.now() >= ticket.deadline) throw new Error("Late fixture outside its window");
            await this.ctx.storage.delete("rehearsal-late-start");
            await this.ctx.container.start({...options, image: this.ctx.container.images["bifrost-linux"],
                env: {...options.env, REHEARSAL_HOLD_LATE_PLACEMENT: "1"}});
            return true;
        }`)
    .replace('case "/v1/retire": return Response.json(await registry().retire(uid, instance, data.closed_at));', `
                case "/v1/retire": {
                    const retired = await registry().retire(uid, instance, data.closed_at);
                    const late = retired.status === "retired" && request.headers.get("x-rehearsal-local-start") === "late-first"
                        && await actor().materializeLate();
                    return Response.json(retired, {headers: {"x-rehearsal-late-placement": late ? "started" : "off"}});
                }`);
  assert.notEqual(withStartFault, local);
  worker.manifest.modules = {[item.meta.main_module]: module(withStartFault)};
  return new Miniflare({cf: false, workers: [
    {dev, config: worker}, outboundRelay(worker.env.CONTAINERS_ORIGIN.value),
  ], containerEngine: {localDocker: {
    socketPath, containerEgressInterceptorImage: config.containers.proxy,
  }}});
}

function runtime(capacity) {
  const current = runtimes.get(capacity.name);
  if (current) return current;
  if (capacity.meta.containers?.length) {
    const mf = containerRuntime(capacity);
    const value = mf.getWorker(capacity.name).then((worker) => ({mf, worker}));
    runtimes.set(capacity.name, value);
    return value;
  }
  const owner = capacity.owner.split(':')[0];
  const revision = capacity.owner.split(':')[2];
  const cohort = [...workers.values()].filter((item) =>
    !item.foreign && !item.meta.containers?.length && item.owner.startsWith(owner + ':')
    && item.owner.split(':')[2] === revision);
  assert.equal(cohort.length, 3);
  const origins = [...new Set(cohort.flatMap(({meta}) =>
    meta.bindings.filter(({name}) => name === 'API_ORIGIN').map(({text}) => text)))];
  assert.equal(origins.length, 1);
  const mf = new Miniflare({cf: false, workers: [...cohort.map(workerConfig), outboundRelay(origins[0])]});
  const value = mf.getWorker(capacity.name).then((worker) => ({mf, worker}));
  runtimes.set(capacity.name, value);
  return value;
}

function nativePlacements() {
  const ids = execFileSync('docker', ['ps', '-aq', '--filter', 'ancestor=' + config.containers.imageId],
    {encoding: 'utf8'}).trim().split(/\s+/).filter(Boolean);
  return ids.length ? JSON.parse(execFileSync('docker', ['inspect', ...ids], {encoding: 'utf8'})) : [];
}

function witnessGuestHook(guest, kind, marker = faultMarker) {
  const matches = guest.Mounts.filter(({Destination}) => Destination === faultDirectory);
  assert.equal(matches.length, 1);
  assert.equal(matches[0].RW, false);
  assert.equal(matches[0].Source, faultSource);
  assert.ok(guest.Config.Env.some(value => value.startsWith('PYTHONPATH=' + faultDirectory + ':')));
  const logs = execFileSync('docker', ['logs', guest.Id], {encoding: 'utf8'});
  assert.ok(logs.split('\n').includes(marker), 'Startup hook did not produce its witness');
  const info = JSON.parse(execFileSync('docker', ['image', 'inspect', guest.Image], {encoding: 'utf8'}))[0];
  const image = config.containers.image;
  if (image.includes('@sha256:')) assert.ok(info.RepoDigests.includes(image));
  const result = {image_digest: image.split('@')[1] ?? null, hook_loaded_from_read_only_mount: true};
  if (guestFatalMode.startsWith('supervisor-seccomp')) {
    const denied = /^bifrost-local-seccomp-denied-bit: (\d+)$/m.exec(logs);
    assert.ok(denied);
    result.denied_bit = Number(denied[1]);
    result.completed_drops = [...logs.matchAll(/^bifrost-local-bounding-drop-succeeded: (\d+)$/gm)]
      .map((entry) => Number(entry[1]));
  }
  if (guestFatalMode === 'post-spawn-seccomp') {
    assert.ok(logs.split('\n').includes('bifrost-local-post-spawn: child killed and reaped'));
    result.guest_killed_and_reaped = true;
  }
  event(kind, result);
}

function placementInventory(application) {
  if (application.foreign) return [{status: {state: 'active'}}];
  const records = [...placements.values()].filter((entry) => entry.application === application.id);
  if (!records.length) return [];
  const native = nativePlacements();
  return records.flatMap((record) => {
    const candidates = native.filter(({Config, Image}) =>
      Image === config.containers.imageId && Config.Env.includes('BIFROST_WORKER_RESOURCE_UID=' + record.uid));
    assert.ok(candidates.length <= 1, 'The provider started one UID more than once');
    const [guest] = candidates;
    if (guest) {
      assert.ok(!guest.Config.Env.some((value) =>
        /^(BIFROST_SECRET_KEY|BIFROST_WORKER_CAPACITY_TOKEN|BIFROST_DATABASE_URL)=/.test(value)));
      if (Date.parse(guest.State.StartedAt) > 0) record.startedAt ??= guest.State.StartedAt;
      if (!guest.State.Running && Date.parse(guest.State.FinishedAt) > 0) {
        record.stoppedAt ??= guest.State.FinishedAt;
        record.exitCode ??= guest.State.ExitCode;
        if (guestFatalMode !== 'off' && !hostedCapabilityModes.includes(guestFatalMode) && record.exitCode && !record.faultEvidence) {
          witnessGuestHook(guest, 'guest-fault-image');
          record.faultEvidence = true;
        }
      }
    } else if (record.startedAt) {
      record.stoppedAt ??= new Date().toISOString();
    }
    if (!record.startedAt || Date.parse(record.startedAt) <= 0) return [];
    // Model Cloudflare's immediate destroy readback only after the exact
    // authenticated stop and real Docker termination. Preserve native failures.
    const exitCode = record.destroyExit137 && record.stoppedAt && !record.exitCode ? 137 : record.exitCode;
    return [{
      id: record.actor, application_id: application.id, image: record.image, started_at: record.startedAt,
      status: {
        state: record.stoppedAt ? (exitCode ? 'failed' : 'stopped') : 'running',
        updated_at: record.stoppedAt ?? record.startedAt, exit_code: exitCode,
      },
    }];
  });
}

function livePlacement(entry) {
  return ['active', 'provisioning', 'running', 'stopping', 'unhealthy'].includes(entry.status.state);
}

function serveIngress(req, res) {
  if (!ingressHost) return res.writeHead(503).end();
  const incoming = new URL(req.url, 'http://127.0.0.1');
  const upstream = request({
    host: ingressHost, port: 8001, path: incoming.pathname + incoming.search,
    method: req.method, headers: {...relayHeaders(req.headers),
      host: relayOnly ? req.headers.host : req.headers['x-rehearsal-host'] ?? req.headers.host},
  }, (response) => {
    if (incoming.pathname.startsWith('/api/sdk/capacity-canary/')) {
      event('canary-sdk', {status: response.statusCode, redirect: req.headers['x-bifrost-canary-redirect'] === '1'});
    }
    const call = sdkCalls.get(req.headers.authorization?.slice(7));
    if (call && incoming.pathname === '/api/sdk/tables/list' && response.statusCode === 200) {
      entered.add(call.execution);
      if (++call.count === 2 && !relayOnly && config.holdSecondSdkRead) {
        heldQueries.set(call.execution, () => {
          if (res.destroyed) return response.destroy();
          res.writeHead(response.statusCode, relayHeaders(response.headers));
          response.pipe(res);
        });
        res.on('close', () => heldQueries.delete(call.execution));
        return;
      }
    }
    res.writeHead(response.statusCode, relayHeaders(response.headers));
    response.pipe(res);
  });
  upstream.on('error', () => res.writeHead(502).end());
  req.on('aborted', () => upstream.destroy());
  req.pipe(upstream);
}

function upgrade(req, socket, head) {
  if (!ingressHost || req.url !== '/api/worker-control') return socket.destroy();
  const headers = {Host: relayOnly ? req.headers.host : req.headers['x-rehearsal-host'] ?? req.headers.host};
  if (req.headers['x-bifrost-ingress-probe']) headers['x-bifrost-ingress-probe'] = req.headers['x-bifrost-ingress-probe'];
  const upstream = new WebSocket(`ws://${ingressHost}:8001${req.url}`, {headers});
  upstream.on('upgrade', (reply) => { req.ingressWitness = reply.headers; });
  upstream.on('error', () => socket.destroy());
  upstream.on('open', () => transport.handleUpgrade(req, socket, head, (worker) => {
    let identity;
    let managedGuest = false;
    const connection = ++connectionSequence;
    const terminate = new Map();
    const challenges = new Set();
    worker.on('message', async (message) => {
      const frame = controlFrame(message);
      if (frame.event === 'hello' && frame.hello?.incarnation_id) {
        identity = frame.hello.incarnation_id;
        if (config.containers && frame.hello.container_release) {
          managedGuest = true;
          worker.pause();
          try {
            await fenceRawTcp(identity);
            if (hostedCapabilityModes.includes(guestFatalMode) && !hostedCapabilityHellos.has(identity)) {
              // Successful instances can disappear before the next placement
              // inventory. Witness the init hook while hello proves it is live.
              const matched = nativePlacements().filter(({Config, Image, State}) => State.Running
                && Image === config.containers.imageId
                && Config.Env.includes('BIFROST_WORKER_INCARNATION_ID=' + identity));
              assert.equal(matched.length, 1);
              witnessGuestHook(matched[0], guestFatalMode, hostedCapabilityMarker);
              hostedCapabilityHellos.add(identity);
            }
          } catch (error) {
            console.error(`Local Container TCP fixture failed: ${error.name}`);
            close(1011);
            return;
          } finally {
            worker.resume();
          }
        }
        if (identity) sockets.set(identity, worker);
        event('hello', {worker: identity, connection});
      } else if (frame.payload?.event === 'result') {
        event('result', {worker: identity, connection, id: frame.payload._event_id, route: frame.payload.route_id,
          attempt: frame.payload.attempt_state});
      }
      if (challenges.delete(frame.payload?.reply)) {
        const denied = frame.payload.result?.denied;
        const checks = ['alternate-origin', 'raw-tcp', 'wrong-host', 'disallowed-route', 'redirect'];
        event('canary-reply', {
          passedChecks: Array.isArray(denied) ? checks.filter((check) => denied.includes(check)) : [],
          failed: Boolean(frame.payload.error_type),
        });
      }
      const pending = terminate.get(frame.payload?.reply);
      if (pending && frame.payload.result?.received) {
        terminate.delete(frame.payload.reply);
        const release = heldQueries.get(pending);
        if (release) {
          heldQueries.delete(pending);
          // Give the real launcher time to persist its stopping state.
          setTimeout(release, 100);
        }
      }
      if (upstream.readyState === WebSocket.OPEN) upstream.send(message.toString());
    });
    upstream.on('message', (message) => {
      const frame = controlFrame(message);
      if (guestFatalMode === 'reconnect' && managedGuest && frame.kind === 'bootstrap'
          && !droppedBootstraps.has(identity)) {
        droppedBootstraps.add(identity);
        event('bootstrap-drop', {worker: identity, connection});
        close(1012);
        return;
      }
      if (frame.kind === 'ack' && frame.payload?.event_id) {
        event('ack', {worker: identity, connection, id: frame.payload.event_id});
      }
      if (frame.kind === 'command' && frame.payload?.action === 'workflow') {
        const command = frame.payload.payload;
        sdkCalls.set(command.context.engine_token, {execution: command.execution_id, count: 0});
        executionByRoute.set(command.route_id, command.execution_id);
        event('dispatch', {worker: identity, connection, route: frame.payload.payload.route_id,
          execution: frame.payload.payload.execution_id});
      }
      if (frame.kind === 'command' && frame.payload?.action === 'capacity_canary') {
        challenges.add(frame.payload.id);
        event('canary-command', {worker: identity});
      }
      if (frame.kind === 'command' && frame.payload?.action === 'terminate') {
        const execution = executionByRoute.get(frame.payload.payload.route_id);
        if (heldQueries.has(execution)) terminate.set(frame.payload.id, execution);
      }
      if (worker.readyState === WebSocket.OPEN) worker.send(message.toString());
    });
    const close = (code, reason) => {
      if (identity && sockets.get(identity) === worker) sockets.delete(identity);
      const valid = [1005, 1006, 1015].includes(code) ? 1012 : code;
      const safeReason = code === 1011 && Buffer.isBuffer(reason)
        && reason.equals(Buffer.from('Container relay transport lost')) ? 'Container relay transport lost' : '';
      if (upstream.readyState === WebSocket.OPEN) upstream.close(valid, safeReason);
      if (worker.readyState === WebSocket.OPEN) worker.close(valid, safeReason);
    };
    worker.on('close', close);
    worker.on('error', () => close(1012));
    upstream.on('close', close);
  }));
}

const relay = createServer(serveIngress);
const edge = relayOnly ? null : tlsServer({key: readFileSync(config.key), cert: readFileSync(config.cert)}, serveIngress);
relay.on('upgrade', upgrade);
edge?.on('upgrade', upgrade);

async function provider(req, res) {
  const url = new URL(req.url, 'http://local.test');
  const path = url.pathname;
  const method = req.method;
  const send = (status, body) => {
    res.writeHead(status, {'Content-Type': 'application/json'});
    res.end(JSON.stringify(body));
  };
  const ok = (result) => send(200, {success: true, result});
  const missing = () => send(404, {success: false});
  const json = async () => JSON.parse(await buffer(req));

  const capacity = path.match(/^\/edge-capacity\/([a-z0-9-]+)(\/.*)$/);
  if (!relayOnly && capacity) {
    const item = workers.get(capacity[1]);
    if (!item?.endpoint.enabled) return missing();
    const {worker} = await runtime(item);
    const body = ['GET', 'HEAD'].includes(method) ? undefined : await buffer(req);
    const container = item.meta.containers?.length;
    const application = container && [...applications.values()].find((value) => value.script === item.name);
    if (container) {
      assert.ok(application && req.headers.authorization === undefined);
      placementInventory(application);
    }
    const headers = relayHeaders(req.headers);
    delete headers['x-rehearsal-local-start'];
    if (startFault !== 'off' && container && capacity[2] === '/v1/egress-probe') {
      const {pin} = JSON.parse(body);
      assert.equal(pin.tenant, 'qualification-canary');
      qualificationStarts.add(pin.uid);
      const first = qualificationStarts.values().next().value;
      if (pin.uid === first || startFault === 'missing-twice') {
        headers['x-rehearsal-local-start'] = startFault === 'rejected' || startFault === 'late-first'
          ? startFault : 'missing';
      }
    }
    if (startFault === 'late-first' && container && capacity[2] === '/v1/retire'
        && JSON.parse(body).pin.uid === qualificationStarts.values().next().value) {
      headers['x-rehearsal-local-start'] = startFault;
    }
    const response = await worker.fetch('https://capacity.test' + capacity[2] + url.search, {method, body, headers});
    const output = Buffer.from(await response.arrayBuffer());
    if (response.headers.get('x-rehearsal-late-placement') === 'started') {
      const {pin} = JSON.parse(body);
      const findLate = () => nativePlacements().find(({Config, State}) => State.Running
        && Config.Env.includes('REHEARSAL_HOLD_LATE_PLACEMENT=1')
        && Config.Env.includes('BIFROST_WORKER_RESOURCE_UID=' + pin.uid));
      const until = Date.now() + 5000;
      let guest = findLate();
      while (!guest && Date.now() < until) {
        await new Promise(resolve => setTimeout(resolve, 100));
        guest = findLate();
      }
      assert.ok(guest, 'Late Docker placement did not become running');
      event('late-placement-started', {started_ms: Date.parse(guest.State.StartedAt), deadline_ms: pin.deadline});
    }
    if (startFault === 'late-first' && container && response.ok && capacity[2] === '/v1/stop') {
      const {destroy} = JSON.parse(output);
      if (destroy?.reason === 'late-placement' && destroy.acknowledged) {
        assert.ok(nativePlacements().every(({Config, State}) => !State.Running
          || !Config.Env.includes('REHEARSAL_HOLD_LATE_PLACEMENT=1')));
        event('late-placement-destroyed', {requested_ms: destroy.requestedAt, stopped_ms: Date.now()});
      }
    }
    if (container && response.ok && ['/v1/start', '/v1/egress-probe'].includes(capacity[2])) {
      const {instance} = JSON.parse(output);
      const {pin} = JSON.parse(body);
      if (instance) {
        assert.match(instance, /^[0-9a-f]{64}$/);
        assert.match(pin.uid, /^[0-9a-f]{32}$/);
        const record = placements.get(instance);
        if (record) assert.equal(record.uid, pin.uid);
        else placements.set(instance, {
          application: application.id, actor: instance, uid: pin.uid,
          image: item.meta.bindings.find(({name}) => name === 'CONTAINERS_PREPARED_IMAGE').text,
        });
      }
    }
    if (destroyExit137 && container && response.ok && capacity[2] === '/v1/stop') {
      const {instance, status, destroy} = JSON.parse(output);
      const record = placements.get(instance);
      if (record && status === 'pending' && destroy?.acknowledged === true) {
        assert.equal(record.application, application.id);
        assert.equal(record.uid, JSON.parse(body).pin.uid);
        if (!record.destroyExit137) event('destroy-137', {exit_code: 137});
        record.destroyExit137 = true;
      }
    }
    res.writeHead(response.status, relayHeaders(Object.fromEntries(response.headers)));
    return res.end(output);
  }

  if (req.headers.authorization !== 'Bearer ' + management) return send(403, {success: false});
  if (path === '/local/evidence') return ok(observations);
  if (path === '/local/entered' && method === 'GET') return ok([...entered]);
  if (path === '/local/held-reads' && method === 'GET') return ok([...heldQueries.keys()]);
  if (path === '/local/ingress' && method === 'POST') {
    const {host} = await json();
    assert.ok(isIPv4(host) && projectAddresses.check(host, 'ipv4') && host !== config.address);
    ingressHost = host;
    return ok({});
  }
  if (relayOnly) return missing();
  if (path === '/local/release-sdk' && method === 'POST') {
    const {execution} = await json();
    const release = heldQueries.get(execution);
    assert.ok(release);
    heldQueries.delete(execution);
    release();
    return ok({});
  }
  if (path === '/local/interrupt' && method === 'POST') {
    const {worker} = await json();
    assert.ok(sockets.get(worker));
    sockets.get(worker).close(1012, 'local qualification transport loss');
    event('interrupt', {worker});
    return ok({});
  }
  if (path === '/local/tunnel-connect' && method === 'POST') {
    const {token} = await json();
    const presented = JSON.parse(Buffer.from(token, 'base64').toString());
    if (presented.s !== tunnel?.secret || presented.t !== tunnel?.record.id || tunnel.record.deleted_at) {
      return send(403, {success: false});
    }
    const id = randomUUID();
    tunnel.sessions.add(id);
    return ok({id});
  }
  if (path === '/local/tunnel-detach' && method === 'POST') {
    const {id} = await json();
    assert.ok(tunnel.sessions.delete(id));
    return ok({});
  }
  if (path === '/client/v4/graphql') {
    const body = await json();
    const samples = {requests: 1, cpuTimeUs: 1000};
    const workerRows = body.variables?.scripts?.map((scriptName) => ({dimensions: {scriptName}, sum: samples})) ??
      [{sum: samples, avg: {sampleInterval: 1}}];
    return send(200, {data: {viewer: {accounts: [{workersInvocationsAdaptive: workerRows,
      durableObjectsInvocationsAdaptiveGroups: []}]}}});
  }
  if (path === '/client/v4/accounts' && method === 'GET') return ok([{id: account, name: 'Rehearsal Account'}]);
  if (path === '/client/v4/zones' && method === 'GET') return ok([
    {id: zone, name: 'example.test', status: 'active', account: {id: account}},
  ]);
  const relative = path.replace(`/client/v4/accounts/${account}`, '');
  if (relative === '') return ok({id: account});
  if (relative === '/entitlements') return ok(['workers.enabled', 'containers.enabled'].map((id) =>
    ({id, deleted_date: '', allocation: {type: 'bool', value: true}})));
  if (relative === '/workers/subdomain') return ok({subdomain: 'rehearsal'});
  if (relative === '/workers/scripts') return ok([...workers.keys()].map((id) => ({id})));
  if (config.containers) {
    if (path === '/local/native-start-fault' && method === 'POST') {
      assert.equal(placements.size, 0);
      const {mode} = await json();
      assert.ok(['rejected', 'missing-once', 'missing-twice', 'late-first'].includes(mode));
      if (mode === 'late-first' && faultDocker === null) {
        faultDocker = await listenFaultDocker(join(dirname(config.ready), 'fault-docker.sock'),
          () => ({mode: guestFatalMode, image: config.containers.image, source: faultSource}));
      }
      startFault = mode;
      return ok(null);
    }
    if (path === '/local/destroy-137' && method === 'POST') {
      assert.equal(placements.size, 0);
      destroyExit137 = true;
      return ok(null);
    }
    if (path === '/local/guest-fatal-mode' && method === 'POST') {
      const {mode} = await json();
      assert.ok(['off', 'fatal', 'reconnect', ...hostedCapabilityModes, ...guestInitFaults].includes(mode));
      if (mode !== 'off' && faultDocker === null) {
        faultDocker = await listenFaultDocker(join(dirname(config.ready), 'fault-docker.sock'),
          () => ({mode: guestFatalMode, image: config.containers.image, source: faultSource}));
      }
      guestFatalMode = mode;
      droppedBootstraps.clear();
      hostedCapabilityHellos.clear();
      return ok(null);
    }
    if (path === '/local/image-preparation-mode' && method === 'POST') {
      const {mode} = await json();
      assert.ok(['error', 'slow'].includes(mode));
      preparationMode = mode;
      return ok(null);
    }
    if (path === '/local/foreign-inventory' && method === 'POST') {
      const {scripts, application, mixed} = await json();
      assert.ok(scripts.length === 4 && workers.size === 0 && applications.size === 0 && images.size === 0);
      const script = scripts[0] + '-other';
      workers.set(script, {foreign: true, meta: {bindings: []}, namespaces: Array.from({length: 23}, (_, index) =>
        ({id: randomBytes(16).toString('hex'), name: script, script, class: `Foreign${index}`}))});
      if (mixed) unattachedNamespaces.push({
        id: randomBytes(16).toString('hex'), name: script + '-detached', class: 'ScopeRegistry',
      });
      for (let index = 0; index < 5; index++) {
        const id = randomBytes(16).toString('hex');
        applications.set(id, {id, account_id: account, name: application + index, script, foreign: true});
      }
      images.set(application + '0', config.containers.digest);
      foreignImages.add(application + '0');
      return ok(null);
    }
    if (path === '/local/trial-script-collision') {
      const {script} = await json();
      if (method === 'POST') {
        assert.ok(!workers.has(script));
        workers.set(script, {foreign: true, collision: true, meta: {bindings: []}, namespaces: []});
      } else if (method === 'DELETE') {
        assert.ok(workers.get(script)?.collision);
        workers.delete(script);
      } else {
        return missing();
      }
      return ok(null);
    }
    const name = 'bifrost-[0-9a-f]{32}-r[1-9][0-9]*';
    const image = path.match(new RegExp('^/local/containers-registry/(' + name + ')$'));
    if (path === '/local/containers-registry' && method === 'GET') {
      return ok([...images.entries()].map(([repository, digest]) => ({repository, digest})));
    }
    if (image) {
      const [, repository] = image;
      if (method === 'POST') {
        const {digest} = await json();
        assert.equal(digest, config.containers.digest);
        assert.ok(!images.has(repository));
        images.set(repository, digest);
        event('container-image-copy', {repository});
      } else if (method === 'DELETE') {
        assert.ok(!foreignImages.has(repository), 'Foreign registry mutation');
        assert.ok(![...applications.values()].some((entry) => entry.name === repository));
        assert.ok(!workers.has(repository + '-containers'));
        assert.ok(images.delete(repository));
        event('container-image-delete', {repository});
      }
      return ok(images.get(repository) ?? null);
    }
    if (relative === '/containers/registries/registry.cloudflare.com/credentials' && method === 'POST') {
      const {permissions, expiration_minutes: expires} = await json();
      assert.deepEqual(permissions, permissions.includes('push') ? ['pull', 'push'] : ['pull']);
      assert.equal(expires, 15);
      return ok({account_id: account, registry_host: 'registry.cloudflare.com', username: 'fixture', password: 'fixture'});
    }
    if (relative === '/containers/image-preparations' && method === 'POST') {
      const {image: digestReference} = await json();
      const target = digestReference.match(new RegExp('^registry\\.cloudflare\\.com/' + account + '/(' + name + ')@(.+)$'));
      assert.ok(target && images.get(target[1]) === target[2]);
      const count = (preparationReads.get(digestReference) ?? 0) + 1;
      preparationReads.set(digestReference, count);
      const status = preparationMode === 'slow' && count <= 2 ? 'pending'
        : preparationMode === 'error' ? 'error' : 'ready';
      event('container-image-preparation', {status});
      return send(status === 'pending' ? 202 : 200, {success: true,
        result: {image: digestReference, status, reason: 'fixture-provider-value'}});
    }
    const inventory = (entry) => {
      const {script, foreign, ...app} = entry;
      const active = placementInventory(entry).filter(livePlacement);
      return {...app, health: {instances: {active: active.length, starting: 0}}};
    };
    if (relative === '/containers/applications') {
      if (method === 'GET') {
        const filter = url.searchParams.get('name');
        const rows = [...applications.values()].filter((entry) => filter === null || entry.name.startsWith(filter));
        if (config.foreignInventory) {
          const offset = Number(url.searchParams.get('page_token') ?? 0);
          const next = offset + 1 < rows.length ? String(offset + 1) : undefined;
          return send(200, {success: true, result: rows.slice(offset, offset + 1).map(inventory),
            result_info: {per_page: Number(url.searchParams.get('per_page') ?? 100), next_page_token: next}});
        }
        return ok(rows.map(inventory));
      }
      if (method === 'POST') {
        const body = await json();
        assert.match(body.name, new RegExp('^' + name + '$'));
        assert.equal(body.scheduling_policy, 'durable_object');
        assert.ok(![...applications.values()].some((entry) => entry.name === body.name));
        assert.ok(images.has(body.name));
        const script = body.name + '-containers';
        const launcher = workers.get(script)?.namespaces.find((entry) => entry.class === 'ContainerLauncher');
        assert.equal(launcher?.id, body.durable_objects.namespace_id);
        const app = {id: randomBytes(16).toString('hex'), account_id: account, ...body, script};
        applications.set(app.id, app);
        event('container-application-create', {id: app.id});
        return ok(inventory(app));
      }
    }
    const application = relative.match(/^\/containers\/applications\/([a-f0-9]{32})(?:\/(instances-v2|instances\/([a-f0-9]{64})))?$/);
    if (application) {
      const [, id, instances, actor] = application;
      const app = applications.get(id);
      if (!app) return missing();
      assert.ok(!app.foreign || method === 'GET', 'Foreign application mutation');
      if (instances) {
        const observed = placementInventory(app);
        if (actor) {
          const record = observed.find((entry) => entry.id === actor);
          return record ? ok(record) : missing();
        }
        const state = url.searchParams.get('state');
        return ok(observed.filter((entry) => state === null || (
          state === 'active' ? livePlacement(entry) : entry.status.state === state
        )));
      }
      if (method === 'DELETE') {
        assert.ok(!placementInventory(app).some(livePlacement));
        applications.delete(id);
        event('container-application-delete', {id});
        return ok(null);
      }
      return ok(inventory(app));
    }
  }
  const namespaces = [...workers.values()].flatMap((item) => item.namespaces).concat(unattachedNamespaces);
  if (relative === '/workers/durable_objects/namespaces') {
    const reply = (rows) => {
      event('namespace-inventory', {ids: rows.map(({id}) => id)});
      if (!config.containers) return ok(rows);
      const page = Number(url.searchParams.get('page') ?? 1);
      const per_page = Math.min(20, Number(url.searchParams.get('per_page') ?? 20));
      const result = rows.slice((page - 1) * per_page, page * per_page);
      return send(200, {success: true, result,
        result_info: {page, per_page, count: result.length, total_count: rows.length}});
    };
    if (lagNamespace) {
      const elapsedMs = Math.floor(performance.now() - lagNamespace.uploadedAt);
      const revision = lagNamespace.revision;
      if (elapsedMs < config.workerNamespaceLagMs) {
        const stale = namespaces.filter(({id}) => id !== lagNamespace.id);
        event('namespace-lag', {revision});
        return reply(stale);
      }
      lagNamespace = undefined;
      event('namespace-lag-cleared', {revision, elapsedMs});
    }
    return reply(namespaces);
  }
  const objects = relative.match(/^\/workers\/durable_objects\/namespaces\/([^/]+)\/objects$/);
  if (objects) return namespaces.some(({id}) => id === objects[1]) ? ok([]) : missing();
  const script = relative.match(/^\/workers\/scripts\/([a-z0-9-]+)(?:\/(settings|deployments|subdomain))?$/);
  if (script) {
    const [, name, child] = script;
    const item = workers.get(name);
    assert.ok(!item?.foreign || method === 'GET', 'Foreign Worker mutation');
    if (method === 'PUT' && !child) {
      assert.ok(!item, 'Unexpected duplicate upload');
      const form = await new Request(url, {method, headers: req.headers, body: await buffer(req)}).formData();
      const meta = JSON.parse(await form.get('metadata').text());
      const modules = Object.fromEntries(await Promise.all([...form.entries()]
        .filter(([key]) => key !== 'metadata').map(async ([key, value]) => [key, module(await value.text())])));
      const owner = meta.bindings.find(({name: key}) => key === 'BIFROST_CAPACITY_OWNER').text;
      workers.set(name, {name, meta, modules, owner, deployment: randomUUID(), version: randomUUID(),
        guestFatalMode: meta.containers?.length ? guestFatalMode : 'off',
        destroyExit137: meta.containers?.length > 0 && destroyExit137,
        endpoint: {enabled: false, previews_enabled: false},
        namespaces: Object.entries(meta.exports)
          .filter(([, value]) => !meta.containers?.length || value.type === 'durable-object').map(([exported]) =>
          ({id: randomBytes(16).toString('hex'), script: name, class: exported}))});
      const revision = Number(owner.split(':')[2]);
      const role = name.split('-').at(-1);
      if (config.workerNamespaceLagMs && role === 'capacity') {
        lagNamespace = {id: workers.get(name).namespaces[0].id, revision, uploadedAt: performance.now()};
      }
      event('upload', {revision, role});
      return ok({id: name});
    }
    if (!item) return missing();
    if (child === 'settings') return ok({bindings: item.meta.bindings.map(({type, text, ...binding}) =>
      type === 'secret_text' ? {type, ...binding} : {type, text, ...binding})});
    if (child === 'deployments') return ok({deployments: [{id: item.deployment,
      versions: [{version_id: item.version, percentage: 100}]}]});
    if (child === 'subdomain') {
      if (method === 'POST') item.endpoint = await json();
      return ok(item.endpoint);
    }
    if (!child && method === 'DELETE') {
      assert.ok(![...applications.values()].some((entry) => entry.script === name));
      const active = await runtimes.get(name);
      if (active) await active.mf.dispose();
      runtimes.delete(name);
      workers.delete(name);
      event('delete', {revision: Number(item.owner.split(':')[2]), role: name.split('-').at(-1)});
      return ok(null);
    }
  }

  if (relative === '/teamnet/routes') {
    assert.equal(tunnel.record.id, url.searchParams.get('tunnel_id'));
    assert.equal(url.searchParams.get('is_deleted'), 'false');
    event('route-list');
    return ok([]);
  }
  if (relative === '/cfd_tunnel') {
    if (method === 'POST') {
      const body = await json();
      assert.ok(!tunnel || tunnel.record.deleted_at);
      tunnel = {record: {id: randomUUID(), name: body.name, account_tag: account, config_src: body.config_src,
        created_at: new Date().toISOString(), deleted_at: null}, secret: body.tunnel_secret, sessions: new Set(),
        version: initialTunnelVersion, config: null};
      if (initialTunnelVersion === 1) {
        tunnel.config = {ingress: [{service: 'http_status:404'}], 'warp-routing': {enabled: false}};
      }
      return ok(tunnel.record);
    }
    return ok(tunnel && !tunnel.record.deleted_at ? [tunnel.record] : []);
  }
  if (tunnel && relative.startsWith('/cfd_tunnel/' + tunnel.record.id)) {
    const suffix = relative.slice('/cfd_tunnel/'.length + tunnel.record.id.length);
    if (suffix === '') {
      if (method === 'PATCH') tunnel.secret = (await json()).tunnel_secret;
      if (method === 'DELETE') {
        assert.equal(tunnel.sessions.size, 0);
        assert.equal(dns, undefined);
        tunnel.record.deleted_at = new Date().toISOString();
      }
      return ok(tunnel.record);
    }
    if (suffix === '/configurations') {
      if (method === 'PUT') {
        tunnel.config = (await json()).config;
        tunnel.version += 1;
      }
      if (method === 'GET' && tunnel.version === initialTunnelVersion) {
        event('initial-tunnel-config', {shape: config.initialTunnelConfig});
      }
      if (tunnel.config === null && config.initialTunnelConfig === 'http_404') return missing();
      return ok({tunnel_id: tunnel.record.id, created_at: tunnel.record.created_at, source: 'cloudflare',
        version: tunnel.version, config: tunnel.config});
    }
    if (suffix === '/connections') {
      if (method === 'DELETE') {
        assert.ok(tunnel.sessions.delete(url.searchParams.get('client_id')));
        event('eviction');
        return ok({});
      }
      return ok([...tunnel.sessions].map((id) => ({id})));
    }
    if (suffix === '/token') return ok(Buffer.from(JSON.stringify({a: account,
      t: tunnel.record.id, s: tunnel.secret})).toString('base64'));
  }
  if (path === `/client/v4/zones/${zone}`) return ok({id: zone, account: {id: account},
    name: 'example.test', status: 'active'});
  const records = `/client/v4/zones/${zone}/dns_records`;
  if (path === records) {
    if (method === 'POST') {
      assert.equal(dns, undefined);
      dns = {...await json(), id: randomBytes(16).toString('hex'), modified_on: new Date().toISOString()};
      return ok(dns);
    }
    return ok(dns?.name === url.searchParams.get('name.exact') ? [dns] : []);
  }
  if (path.startsWith(records + '/')) {
    if (path !== records + '/' + dns?.id) return missing();
    if (method === 'DELETE') {
      dns = undefined;
      return ok({});
    }
    return ok(dns);
  }
  throw Error('Unexpected local provider operation: ' + method + ' ' + path);
}

const api = createServer((req, res) => provider(req, res).catch((error) => {
  console.error(error.name, error.message);
  res.writeHead(500).end();
}));
await Promise.all([
  new Promise((resolve) => relay.listen(relayOnly ? config.relayPort : 0, '127.0.0.1', resolve)),
  edge && new Promise((resolve) => edge.listen(config.edgePort, config.address, resolve)),
  new Promise((resolve) => api.listen(config.providerPort, relayOnly ? '127.0.0.1' : config.address, resolve)),
]);
writeFileSync(config.ready, 'ready\n');

process.once('SIGTERM', async () => {
  await Promise.allSettled([...runtimes.values()].map(async (entry) => (await entry).mf.dispose()));
  process.exit(0);
});

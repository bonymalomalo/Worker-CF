/**
 * BonyBlog Cloudflare Worker relay.
 * HTTP requests and WebSocket frames are forwarded to the configured backend.
 * No V2Ray payload parsing, database, or application logic runs here.
 */

const HOP_BY_HOP = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "trailers",
  "transfer-encoding",
  "upgrade",
  "host",
]);

function getConfig(env) {
  const backend = String(env.BACKEND_URL || "").replace(/\/+$/, "");
  const token = String(env.FRONTEND_SHARED_TOKEN || "").trim();
  if (!backend) throw new Error("BACKEND_URL is required");
  const parsed = new URL(backend);
  if (parsed.protocol !== "https:" && env.ALLOW_INSECURE_BACKEND !== "true") {
    throw new Error("BACKEND_URL must use HTTPS");
  }
  if (parsed.protocol !== "https:" && parsed.protocol !== "http:") {
    throw new Error("BACKEND_URL must be an HTTP(S) URL");
  }
  if (token.length < 32) {
    throw new Error("FRONTEND_SHARED_TOKEN must contain at least 32 characters");
  }
  return { backend, token };
}

function targetUrl(request, backend) {
  const incoming = new URL(request.url);
  return `${backend}${incoming.pathname}${incoming.search}`;
}

function forwardedHeaders(request, token, websocket = false) {
  const headers = new Headers(request.headers);
  for (const name of [...headers.keys()]) {
    const lower = name.toLowerCase();
    if (HOP_BY_HOP.has(lower) || lower === "x-frontend-token") {
      headers.delete(name);
    }
    // The Worker creates a fresh upstream WebSocket handshake. Only the
    // requested subprotocol is meaningful to the upstream application.
    if (websocket && lower.startsWith("sec-websocket-") && lower !== "sec-websocket-protocol") {
      headers.delete(name);
    }
  }
  headers.set("X-Frontend-Token", token);
  const clientIp = request.headers.get("CF-Connecting-IP");
  if (clientIp) {
    const prior = request.headers.get("X-Forwarded-For");
    headers.set("X-Forwarded-For", prior ? `${prior}, ${clientIp}` : clientIp);
  }
  headers.set("X-Forwarded-Proto", new URL(request.url).protocol.replace(":", ""));
  return headers;
}

function errorResponse(message, status = 502) {
  return new Response(message, {
    status,
    headers: { "content-type": "text/plain; charset=utf-8", "cache-control": "no-store" },
  });
}

async function websocketRelay(request, env, config) {
  const headers = forwardedHeaders(request, config.token, true);
  headers.set("Upgrade", "websocket");

  let upstreamResponse;
  try {
    upstreamResponse = await fetch(targetUrl(request, config.backend), {
      method: "GET",
      headers,
    });
  } catch (_error) {
    return errorResponse("Backend WebSocket unavailable.");
  }

  if (upstreamResponse.status !== 101 || !upstreamResponse.webSocket) {
    // Do not expose backend response details or credentials to the caller.
    return errorResponse("Backend did not accept the WebSocket connection.");
  }

  const upstream = upstreamResponse.webSocket;
  const pair = new WebSocketPair();
  const client = pair[0];
  const workerSocket = pair[1];

  workerSocket.accept();
  upstream.accept();

  const relay = (source, destination) => {
    source.addEventListener("message", (event) => {
      try {
        destination.send(event.data);
      } catch (_error) {
        try { destination.close(1011, "Relay error"); } catch (_) {}
      }
    });
    source.addEventListener("close", (event) => {
      try { destination.close(event.code || 1000, event.reason || ""); } catch (_) {}
    });
    source.addEventListener("error", () => {
      try { destination.close(1011, "WebSocket error"); } catch (_) {}
    });
  };

  relay(workerSocket, upstream);
  relay(upstream, workerSocket);

  const responseHeaders = new Headers();
  const selectedProtocol = upstreamResponse.headers.get("Sec-WebSocket-Protocol");
  if (selectedProtocol) responseHeaders.set("Sec-WebSocket-Protocol", selectedProtocol);
  return new Response(null, { status: 101, webSocket: client, headers: responseHeaders });
}

async function httpRelay(request, config) {
  const headers = forwardedHeaders(request, config.token, false);
  const method = request.method.toUpperCase();
  const init = {
    method,
    headers,
    redirect: "manual",
  };
  if (method !== "GET" && method !== "HEAD") init.body = request.body;

  let upstream;
  try {
    upstream = await fetch(targetUrl(request, config.backend), init);
  } catch (_error) {
    return errorResponse("Backend HTTP unavailable.");
  }

  const responseHeaders = new Headers(upstream.headers);
  for (const name of [...responseHeaders.keys()]) {
    if (HOP_BY_HOP.has(name.toLowerCase())) responseHeaders.delete(name);
  }
  responseHeaders.delete("set-cookie2");
  return new Response(upstream.body, {
    status: upstream.status,
    statusText: upstream.statusText,
    headers: responseHeaders,
  });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/_frontend_health" && request.method === "GET") {
      return Response.json({ ok: true, service: "bonyblog-frontend-relay" }, {
        headers: { "cache-control": "no-store" },
      });
    }

    let config;
    try {
      config = getConfig(env);
    } catch (error) {
      // Configuration errors are intentionally generic in public responses.
      return errorResponse("Frontend relay is not configured.", 500);
    }

    if ((request.headers.get("Upgrade") || "").toLowerCase() === "websocket") {
      return websocketRelay(request, env, config);
    }
    return httpRelay(request, config);
  },
};

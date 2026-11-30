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

const FETCH_TIMEOUT_MS = 30_000;
const WS_CLOSE_INTERNAL = 1011;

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
    if (
      websocket &&
      lower.startsWith("sec-websocket-") &&
      lower !== "sec-websocket-protocol"
    ) {
      headers.delete(name);
    }
  }
  headers.set("X-Frontend-Token", token);
  const clientIp = request.headers.get("CF-Connecting-IP");
  if (clientIp) {
    const prior = request.headers.get("X-Forwarded-For");
    headers.set("X-Forwarded-For", prior ? `${prior}, ${clientIp}` : clientIp);
  }
  headers.set(
    "X-Forwarded-Proto",
    new URL(request.url).protocol.replace(":", "")
  );
  return headers;
}

function errorResponse(message, status = 502) {
  return new Response(message, {
    status,
    headers: {
      "content-type": "text/plain; charset=utf-8",
      "cache-control": "no-store",
    },
  });
}

async function fetchWithTimeout(url, init, timeoutMs = FETCH_TIMEOUT_MS) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    return await fetch(url, { ...init, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

function safeClose(ws, code, reason) {
  try {
    // 0 = CONNECTING, 1 = OPEN, 2 = CLOSING, 3 = CLOSED
    if (ws.readyState === 0 || ws.readyState === 1) {
      ws.close(code, reason || "");
    }
  } catch (_) {
    /* never throw from cleanup */
  }
}

async function websocketRelay(request, config) {
  const headers = forwardedHeaders(request, config.token, true);
  headers.set("Upgrade", "websocket");

  let upstreamResponse;
  try {
    upstreamResponse = await fetchWithTimeout(
      targetUrl(request, config.backend),
      { method: "GET", headers }
    );
  } catch (error) {
    console.error("Upstream WebSocket fetch failed:", error);
    return errorResponse("Backend WebSocket unavailable.");
  }

  if (upstreamResponse.status !== 101 || !upstreamResponse.webSocket) {
    // Drain the body to release resources, then reply generically.
    try {
      if (upstreamResponse.body) await upstreamResponse.body.cancel();
    } catch (_) {}
    return errorResponse("Backend did not accept the WebSocket connection.");
  }

  const upstream = upstreamResponse.webSocket;
  const pair = new WebSocketPair();
  const client = pair[0];
  const workerSocket = pair[1];

  try {
    workerSocket.accept();
    upstream.accept();
  } catch (error) {
    console.error("WebSocket accept failed:", error);
    safeClose(workerSocket, WS_CLOSE_INTERNAL, "Accept failed");
    safeClose(upstream, WS_CLOSE_INTERNAL, "Accept failed");
    return errorResponse("WebSocket accept failed.");
  }

  let closed = false;

  const relay = (source, destination) => {
    source.addEventListener("message", (event) => {
      if (closed) return;
      try {
        destination.send(event.data);
      } catch (error) {
        console.error("WebSocket relay send failed:", error);
        closed = true;
        safeClose(destination, WS_CLOSE_INTERNAL, "Relay error");
        safeClose(source, WS_CLOSE_INTERNAL, "Relay error");
      }
    });

    source.addEventListener("close", (event) => {
      if (closed) return;
      closed = true;
      const code = event.code || 1000;
      // Sanitize the reason to avoid RangeError (>123 bytes) from close()
      const reason = String(event.reason || "").slice(0, 123);
      safeClose(destination, code, reason);
    });

    source.addEventListener("error", (event) => {
      if (closed) return;
      closed = true;
      console.error("WebSocket error event:", event);
      safeClose(destination, WS_CLOSE_INTERNAL, "WebSocket error");
    });
  };

  relay(workerSocket, upstream);
  relay(upstream, workerSocket);

  const responseHeaders = new Headers();
  const selectedProtocol = upstreamResponse.headers.get("Sec-WebSocket-Protocol");
  if (selectedProtocol) {
    responseHeaders.set("Sec-WebSocket-Protocol", selectedProtocol);
  }

  try {
    return new Response(null, {
      status: 101,
      webSocket: client,
      headers: responseHeaders,
    });
  } catch (error) {
    console.error("WebSocket response creation failed:", error);
    closed = true;
    safeClose(client, WS_CLOSE_INTERNAL, "Handshake failed");
    safeClose(upstream, WS_CLOSE_INTERNAL, "Handshake failed");
    return errorResponse("WebSocket handshake failed.");
  }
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
    upstream = await fetchWithTimeout(targetUrl(request, config.backend), init);
  } catch (error) {
    console.error("Upstream HTTP fetch failed:", error);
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
  async fetch(request, env, _ctx) {
    // Top-level try/catch: absolutely prevent 1101 from escaping.
    try {
      let url;
      try {
        url = new URL(request.url);
      } catch (_) {
        return errorResponse("Invalid request URL.", 400);
      }

      if (url.pathname === "/_frontend_health" && request.method === "GET") {
        return new Response(
          JSON.stringify({ ok: true, service: "bonyblog-frontend-relay" }),
          {
            status: 200,
            headers: {
              "content-type": "application/json; charset=utf-8",
              "cache-control": "no-store",
            },
          }
        );
      }

      let config;
      try {
        config = getConfig(env);
      } catch (error) {
        console.error("Relay configuration error:", error.message);
        return errorResponse("Frontend relay is not configured.", 500);
      }

      const upgrade = (request.headers.get("Upgrade") || "").toLowerCase();
      if (upgrade === "websocket") {
        return await websocketRelay(request, config);
      }
      return await httpRelay(request, config);
    } catch (error) {
      // Last-resort guard. Any uncaught error becomes a clean 500 instead of 1101.
      console.error("Unhandled relay error:", error);
      return errorResponse("Relay internal error.", 500);
    }
  },
};

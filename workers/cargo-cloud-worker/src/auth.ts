export interface AuthEnv {
  CARGO_CLOUD_TOKEN?: string;
  ACCESS_TEAM_DOMAIN?: string;
  ACCESS_AUD?: string;
}

export type AuthDecision =
  | { ok: true; method: "bearer" | "access" }
  | { ok: false; status: 401 | 503; reason: string };

/** Constant-time byte comparison to avoid timing side-channels on bearer tokens. */
export function constantTimeEqual(a: string, b: string): boolean {
  const enc = new TextEncoder();
  const ab = enc.encode(a);
  const bb = enc.encode(b);
  if (ab.length !== bb.length) {
    return false;
  }
  let diff = 0;
  for (let i = 0; i < ab.length; i++) {
    diff |= (ab[i] ?? 0) ^ (bb[i] ?? 0);
  }
  return diff === 0;
}

/**
 * Fail-closed request authentication at the Worker edge.
 *
 * Accepts either:
 * 1. `Authorization: Bearer <CARGO_CLOUD_TOKEN>` (when configured), or
 * 2. `Cf-Access-Jwt-Assertion` verified against Cloudflare Access JWKS (when configured).
 *
 * If neither auth mechanism is configured, every request is rejected with 503.
 */
export async function authorizeRequest(
  request: Request,
  env: AuthEnv,
): Promise<AuthDecision> {
  const hasBearerConfig = Boolean(env.CARGO_CLOUD_TOKEN && env.CARGO_CLOUD_TOKEN.length > 0);
  const hasAccessConfig = Boolean(env.ACCESS_TEAM_DOMAIN && env.ACCESS_AUD);

  if (!hasBearerConfig && !hasAccessConfig) {
    return {
      ok: false,
      status: 503,
      reason: "authentication is not configured on this cargo-cloud Worker",
    };
  }

  if (hasBearerConfig && env.CARGO_CLOUD_TOKEN) {
    const header = request.headers.get("Authorization");
    if (header?.startsWith("Bearer ")) {
      const provided = header.slice("Bearer ".length);
      if (constantTimeEqual(provided, env.CARGO_CLOUD_TOKEN)) {
        return { ok: true, method: "bearer" };
      }
    }
  }

  if (hasAccessConfig && env.ACCESS_TEAM_DOMAIN && env.ACCESS_AUD) {
    const jwt = request.headers.get("Cf-Access-Jwt-Assertion");
    if (jwt) {
      const valid = await verifyAccessJwt(jwt, env.ACCESS_TEAM_DOMAIN, env.ACCESS_AUD);
      if (valid) {
        return { ok: true, method: "access" };
      }
    }
  }

  return { ok: false, status: 401, reason: "unauthorized" };
}

interface Jwk {
  kid?: string;
  kty: string;
  n?: string;
  e?: string;
  alg?: string;
}

function base64UrlDecode(input: string): Uint8Array<ArrayBuffer> {
  const padded = input.replace(/-/g, "+").replace(/_/g, "/") + "===".slice((input.length + 3) % 4);
  const raw = atob(padded);
  const bytes = new Uint8Array(new ArrayBuffer(raw.length));
  for (let i = 0; i < raw.length; i++) {
    bytes[i] = raw.charCodeAt(i);
  }
  return bytes;
}

async function verifyAccessJwt(
  token: string,
  teamDomain: string,
  expectedAud: string,
): Promise<boolean> {
  const parts = token.split(".");
  if (parts.length !== 3) {
    return false;
  }
  const [headerB64, payloadB64, sigB64] = parts;
  if (!headerB64 || !payloadB64 || !sigB64) {
    return false;
  }

  try {
    const header = JSON.parse(new TextDecoder().decode(base64UrlDecode(headerB64))) as {
      kid?: string;
      alg?: string;
    };
    const payload = JSON.parse(new TextDecoder().decode(base64UrlDecode(payloadB64))) as {
      aud?: string | string[];
      exp?: number;
      nbf?: number;
    };

    const nowSec = Math.floor(Date.now() / 1000);
    if (typeof payload.exp !== "number" || payload.exp <= nowSec) {
      return false;
    }
    if (typeof payload.nbf === "number" && payload.nbf > nowSec + 30) {
      return false;
    }
    const audList = Array.isArray(payload.aud)
      ? payload.aud
      : typeof payload.aud === "string"
        ? [payload.aud]
        : [];
    if (!audList.includes(expectedAud)) {
      return false;
    }

    const certsUrl = `https://${teamDomain.replace(/^https?:\/\//, "").replace(/\/+$/, "")}/cdn-cgi/access/certs`;
    const certsRes = await fetch(certsUrl);
    if (!certsRes.ok) {
      return false;
    }
    const certs = (await certsRes.json()) as { keys?: Jwk[] };
    const key = certs.keys?.find((k) => !header.kid || k.kid === header.kid);
    if (!key) {
      return false;
    }

    const cryptoKey = await crypto.subtle.importKey(
      "jwk",
      key as JsonWebKey,
      { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
      false,
      ["verify"],
    );
    const data = new TextEncoder().encode(`${headerB64}.${payloadB64}`);
    const sig = base64UrlDecode(sigB64);
    return await crypto.subtle.verify("RSASSA-PKCS1-v1_5", cryptoKey, sig, data);
  } catch {
    return false;
  }
}

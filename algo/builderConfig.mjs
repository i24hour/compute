/**
 * Opt-in Polymarket V2 Builder Program configuration helpers.
 */

const BYTES32_HEX_RE = /^[0-9a-fA-F]{64}$/;
const ALL_ZERO_HEX_RE = /^0{64}$/;

/**
 * Resolve optional builderConfig from environment variables.
 *
 * Returns `{ builderCode }` with a normalized `0x`-prefixed lowercase 32-byte
 * hex string when `POLYMARKET_BUILDER_CODE` is valid, or `undefined` when unset
 * or invalid.
 *
 * @param {NodeJS.ProcessEnv | Record<string, string | undefined>} [env]
 * @param {{ warn?: (message: string) => void }} [options]
 * @returns {{ builderCode: string } | undefined}
 */
export function resolveBuilderConfig(env = process.env, { warn = console.warn } = {}) {
  const raw = env?.POLYMARKET_BUILDER_CODE;
  if (typeof raw !== "string" || raw.trim() === "") {
    return undefined;
  }

  const hex = raw.trim().replace(/^0[xX]/, "");
  if (!BYTES32_HEX_RE.test(hex) || ALL_ZERO_HEX_RE.test(hex)) {
    warn("[WARN] Ignoring invalid POLYMARKET_BUILDER_CODE (expected non-zero 32-byte hex string)");
    return undefined;
  }

  return { builderCode: `0x${hex.toLowerCase()}` };
}

/**
 * Build L2 `ClobClient` constructor options with optional proxy funder and
 * optional Builder Program attribution.
 *
 * @param {{
 *   host: string,
 *   chain: number,
 *   signer: unknown,
 *   creds: unknown,
 *   env?: NodeJS.ProcessEnv | Record<string, string | undefined>,
 *   warn?: (message: string) => void,
 * }} params
 * @returns {Record<string, unknown>}
 */
export function buildL2ClientOptions({
  host,
  chain,
  signer,
  creds,
  env = process.env,
  warn = console.warn,
}) {
  /** @type {Record<string, unknown>} */
  const opts = {
    host,
    chain,
    signer,
    creds,
    throwOnError: true,
  };

  if (env?.FUNDER_ADDRESS) {
    opts.funder = env.FUNDER_ADDRESS;
    opts.signatureType = Number(env.SIGNATURE_TYPE || "1");
  }

  const builderConfig = resolveBuilderConfig(env, { warn });
  if (builderConfig) {
    opts.builderConfig = builderConfig;
  }

  return opts;
}

import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { buildL2ClientOptions, resolveBuilderConfig } from "./builderConfig.mjs";

function makeWarnRecorder() {
  const warnings = [];
  return {
    warnings,
    warn: (msg) => warnings.push(msg),
  };
}

describe("resolveBuilderConfig", () => {
  it("returns undefined silently when unset, empty, or whitespace-only", () => {
    for (const env of [{}, { POLYMARKET_BUILDER_CODE: undefined }, { POLYMARKET_BUILDER_CODE: "" }, { POLYMARKET_BUILDER_CODE: "   \t\n " }]) {
      const { warnings, warn } = makeWarnRecorder();
      const result = resolveBuilderConfig(env, { warn });
      assert.equal(result, undefined);
      assert.equal(warnings.length, 0);
    }
  });

  it("normalizes valid 0x-prefixed mixed-case code with surrounding whitespace", () => {
    const rawHex = "AbCdEf0123456789".repeat(4);
    const { warnings, warn } = makeWarnRecorder();
    const result = resolveBuilderConfig(
      { POLYMARKET_BUILDER_CODE: `  0x${rawHex}  ` },
      { warn },
    );
    assert.deepEqual(result, { builderCode: `0x${rawHex.toLowerCase()}` });
    assert.equal(warnings.length, 0);
  });

  it("normalizes valid 0X-prefixed and bare 64-hex codes", () => {
    const rawHex = "12ABcd34ef567890".repeat(4);
    for (const value of [`0X${rawHex}`, rawHex]) {
      const { warnings, warn } = makeWarnRecorder();
      const result = resolveBuilderConfig(
        { POLYMARKET_BUILDER_CODE: value },
        { warn },
      );
      assert.deepEqual(result, { builderCode: `0x${rawHex.toLowerCase()}` });
      assert.equal(warnings.length, 0);
    }
  });

  it("warns and returns undefined for all-zero 32-byte codes", () => {
    for (const value of [`0x${"0".repeat(64)}`, "0".repeat(64)]) {
      const { warnings, warn } = makeWarnRecorder();
      const result = resolveBuilderConfig(
        { POLYMARKET_BUILDER_CODE: value },
        { warn },
      );
      assert.equal(result, undefined);
      assert.equal(warnings.length, 1);
      assert.match(warnings[0], /Ignoring invalid POLYMARKET_BUILDER_CODE/);
    }
  });

  it("warns and returns undefined for invalid lengths or non-hex strings", () => {
    const invalidInputs = [
      "0x1234",
      `0x${"a".repeat(66)}`,
      `0x${"g".repeat(64)}`,
      "not-a-code",
    ];
    for (const value of invalidInputs) {
      const { warnings, warn } = makeWarnRecorder();
      const result = resolveBuilderConfig(
        { POLYMARKET_BUILDER_CODE: value },
        { warn },
      );
      assert.equal(result, undefined);
      assert.equal(warnings.length, 1);
      assert.match(warnings[0], /Ignoring invalid POLYMARKET_BUILDER_CODE/);
    }
  });
});

describe("buildL2ClientOptions", () => {
  const baseParams = {
    host: "https://clob.polymarket.com",
    chain: 137,
    signer: { account: "0xmockSigner" },
    creds: { key: "k", secret: "s", passphrase: "p" },
  };

  it("preserves core options and omits builderConfig when unset", () => {
    const { warnings, warn } = makeWarnRecorder();
    const opts = buildL2ClientOptions({ ...baseParams, env: {}, warn });

    assert.equal(opts.host, baseParams.host);
    assert.equal(opts.chain, baseParams.chain);
    assert.equal(opts.signer, baseParams.signer);
    assert.equal(opts.creds, baseParams.creds);
    assert.equal(opts.throwOnError, true);
    assert.equal("builderConfig" in opts, false);
    assert.equal("funder" in opts, false);
    assert.equal(warnings.length, 0);
  });

  it("preserves FUNDER_ADDRESS and SIGNATURE_TYPE (default 1 and explicit 2)", () => {
    const defaultSigOpts = buildL2ClientOptions({
      ...baseParams,
      env: { FUNDER_ADDRESS: "0x1111111111111111111111111111111111111111" },
    });
    assert.equal(defaultSigOpts.funder, "0x1111111111111111111111111111111111111111");
    assert.equal(defaultSigOpts.signatureType, 1);

    const explicitSigOpts = buildL2ClientOptions({
      ...baseParams,
      env: {
        FUNDER_ADDRESS: "0x2222222222222222222222222222222222222222",
        SIGNATURE_TYPE: "2",
      },
    });
    assert.equal(explicitSigOpts.funder, "0x2222222222222222222222222222222222222222");
    assert.equal(explicitSigOpts.signatureType, 2);
  });

  it("attaches normalized builderConfig only when POLYMARKET_BUILDER_CODE is valid", () => {
    const validHex = "ab".repeat(32);
    const opts = buildL2ClientOptions({
      ...baseParams,
      env: { POLYMARKET_BUILDER_CODE: `0x${validHex.toUpperCase()}` },
    });
    assert.deepEqual(opts.builderConfig, { builderCode: `0x${validHex}` });

    const { warnings, warn } = makeWarnRecorder();
    const invalidOpts = buildL2ClientOptions({
      ...baseParams,
      env: { POLYMARKET_BUILDER_CODE: "bad" },
      warn,
    });
    assert.equal("builderConfig" in invalidOpts, false);
    assert.equal(warnings.length, 1);
  });
});

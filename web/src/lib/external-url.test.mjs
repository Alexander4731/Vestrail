import assert from "node:assert/strict";
import test from "node:test";
import { safeExternalUrl } from "./external-url.ts";

test("asset links require absolute HTTP(S) URLs without embedded credentials", () => {
  assert.equal(safeExternalUrl("https://example.invalid/report?q=one"), "https://example.invalid/report?q=one");
  assert.equal(safeExternalUrl("http://example.invalid:8080"), "http://example.invalid:8080/");
  for (const value of [null, "", "/report", "//example.invalid", "file:///report", "data:text/plain,fixture", "https://fixture@example.invalid"]) {
    assert.equal(safeExternalUrl(value), undefined);
  }
});

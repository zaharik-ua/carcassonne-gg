import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

// Each Player Hub page is one self-contained file, so the case view lives in both pages that show a case.
const read = (file) => readFileSync(new URL(`../../gg-html/player-hub/${file}`, import.meta.url), "utf8");
const caseView = (html) => html.match(/<!-- CASE VIEW BEGIN[\s\S]*?<!-- CASE VIEW END -->/g) || [];

test("cases.html and dashboard.html carry the same case view, once each", () => {
  const cases = caseView(read("cases.html"));
  const dashboard = caseView(read("dashboard.html"));
  assert.equal(cases.length, 1);
  assert.equal(dashboard.length, 1);
  assert.equal(dashboard[0], cases[0], "copy the CASE VIEW block of cases.html into dashboard.html");
  assert.match(cases[0], /window\.GGCases = \{\s*mountCase, mountComments/);
});

test("the case view comes before the page code that uses it", () => {
  for (const file of ["cases.html", "dashboard.html"]) {
    const html = read(file);
    const end = html.indexOf("<!-- CASE VIEW END -->");
    const use = html.indexOf("window.GGCases", end);
    assert.ok(end > 0 && use > end, file);
  }
});

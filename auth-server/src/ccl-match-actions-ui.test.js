import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

// Each Player Hub page is one self-contained file, so the Dashboard carries a copy of the CCL match code.
const read = (file) => readFileSync(new URL(`../../gg-html/player-hub/${file}`, import.meta.url), "utf8");

test("the CCL match code of dashboard.html equals the code of tournaments.html", () => {
  const tournaments = read("tournaments.html");
  const dashboard = read("dashboard.html");
  const shared = dashboard.match(/\/\/ SHARED BEGIN\n([\s\S]*?)\n {2}\/\/ SHARED END/)?.[1] || "";
  const functions = shared.match(/^ {2}(?:async )?function [\s\S]*?^ {2}\}/gm) || [];
  const values = shared.match(/^ {2}(?:const|let) [\s\S]*?;$/gm) || [];
  assert.ok(functions.length > 40 && values.length > 10);
  [...functions, ...values].forEach((code) => {
    assert.ok(tournaments.includes(code), `copy from tournaments.html: ${code.trim().split("\n")[0]}`);
  });
  assert.match(shared, /function addCclPlayerActions\(actions, match\)/);
});

test("My matches shows the player's buttons and the proposal panel, without the paging row", () => {
  const dashboard = read("dashboard.html");
  assert.ok(dashboard.indexOf("window.GGCclMatch = {") < dashboard.indexOf("window.GGCclMatch?.setOnChange("));
  const section = dashboard.match(/function renderMyDuelsSection[\s\S]*?^ {2}\}/m)[0];
  assert.doesNotMatch(section, /pager/);
  const row = dashboard.match(/function renderMyDuel\(item\)[\s\S]*?^ {2}\}/m)[0];
  assert.match(row, /ccl\.actions\(item\.ccl\)/);
  assert.match(row, /proposalPanel\(item\.ccl\)/);
  assert.match(row, /Time\\nTBD/);
});

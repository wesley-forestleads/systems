import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REPO_ROOT = path.resolve(__dirname, '..');
const FLOW_PATH = path.join(REPO_ROOT, 'flows', 'tools', 'personalize_one_call.yml');
const VALIDATOR_PATH = path.join(REPO_ROOT, 'scripts', 'personalize_validator.js');

/**
 * Extracts a task's GraalVM JS script block from personalize_one_call.yml,
 * substitutes Pebble expressions with test values, and executes it in node:vm.
 */
function extractTaskScript(yamlText, taskId) {
  const marker = `  - id: ${taskId}\n`;
  const startIdx = yamlText.indexOf(marker);
  assert.ok(startIdx >= 0, `Task ${taskId} not found in YAML`);
  const afterTask = yamlText.slice(startIdx + marker.length);
  const scriptMarker = '    script: |\n';
  const sIdx = afterTask.indexOf(scriptMarker);
  assert.ok(sIdx >= 0, `script: | not found in task ${taskId}`);
  const afterScript = afterTask.slice(sIdx + scriptMarker.length);
  const lines = afterScript.split('\n');
  const collected = [];
  for (const line of lines) {
    if (line.trim() === '') {
      collected.push('');
      continue;
    }
    if (!line.startsWith('      ')) break;
    collected.push(line.slice(6));
  }
  return collected.join('\n');
}

function extractVarBlock(yamlText, varName) {
  const marker = `  ${varName}: |\n`;
  const idx = yamlText.indexOf(marker);
  if (idx < 0) return '';
  const after = yamlText.slice(idx + marker.length);
  const lines = after.split('\n');
  const collected = [];
  for (const line of lines) {
    if (line.trim() === '') {
      collected.push('');
      continue;
    }
    if (!line.startsWith('    ')) break;
    collected.push(line.slice(4));
  }
  return collected.join('\n');
}

function runFlowEval({ siteText, pass1Code, pass1Body, pass2Code, pass2Body }) {
  const yamlText = fs.readFileSync(FLOW_PATH, 'utf8').replace(/\r\n/g, '\n');
  const validatorJs = extractVarBlock(yamlText, 'validator_js');

  const renderPebble = (script, map) => {
    let out = script;
    if (validatorJs) {
      out = out.replace(/\{\{\s*vars\.validator_js\s*\}\}/g, () => validatorJs);
    }
    for (const [pattern, val] of map) {
      out = out.replace(pattern, () => JSON.stringify(val));
    }
    return out;
  };

  const checkFirstRaw = extractTaskScript(yamlText, 'check_first');
  const checkFirstJs = renderPebble(checkFirstRaw, [
    [/\{\{\s*\(\(inputs\.site_text \| trim\) != ''\) \| toJson\s*\}\}/g, siteText.trim() !== ''],
    [/\{\{\s*inputs\.site_text \| toJson\s*\}\}/g, siteText],
    [/\{\{\s*\(outputs\.call\.body \?\? null\) \| toJson\s*\}\}/g, pass1Body],
    [/\{\{\s*\(outputs\.call\.code \?\? null\) \| toJson\s*\}\}/g, pass1Code],
    [/\{\{\s*vars\.price_input_usd_per_million \| toJson\s*\}\}/g, '0.30'],
    [/\{\{\s*vars\.price_cache_hit_usd_per_million \| toJson\s*\}\}/g, '0.006'],
    [/\{\{\s*vars\.price_output_usd_per_million \| toJson\s*\}\}/g, '1.20'],
  ]);
  const fn1 = vm.runInNewContext(checkFirstJs);
  const first = typeof fn1 === 'function' ? fn1() : fn1;

  const buildResultRaw = extractTaskScript(yamlText, 'build_result');
  const map2 = [
    [/\{\{\s*outputs\.check_first\.outputs\.ok \| toJson\s*\}\}/g, first.ok],
    [/\{\{\s*outputs\.check_first\.outputs\.needs_retry \| toJson\s*\}\}/g, first.needs_retry],
    [/\{\{\s*outputs\.check_first\.outputs\.personalization \| toJson\s*\}\}/g, first.personalization],
    [/\{\{\s*outputs\.check_first\.outputs\.personalization_source \| toJson\s*\}\}/g, first.personalization_source],
    [/\{\{\s*outputs\.check_first\.outputs\.case_study_line \| toJson\s*\}\}/g, first.case_study_line],
    [/\{\{\s*outputs\.check_first\.outputs\.achievement_line \| toJson\s*\}\}/g, first.achievement_line],
    [/\{\{\s*outputs\.check_first\.outputs\.target_icp \| toJson\s*\}\}/g, first.target_icp],
    [/\{\{\s*outputs\.check_first\.outputs\.variable_1 \| toJson\s*\}\}/g, first.variable_1],
    [/\{\{\s*outputs\.check_first\.outputs\.research_json \| toJson\s*\}\}/g, first.research_json],
    [/\{\{\s*outputs\.check_first\.outputs\.input_tokens \| toJson\s*\}\}/g, first.input_tokens],
    [/\{\{\s*outputs\.check_first\.outputs\.output_tokens \| toJson\s*\}\}/g, first.output_tokens],
    [/\{\{\s*outputs\.check_first\.outputs\.cost_usd \| toJson\s*\}\}/g, first.cost_usd],
    [/\{\{\s*outputs\.check_first\.outputs\.error \| toJson\s*\}\}/g, first.error],
    [/\{\{\s*outputs\.check_first\.outputs\.first_raw_content \| toJson\s*\}\}/g, first.first_raw_content],
    [/\{\{\s*inputs\.site_text \| toJson\s*\}\}/g, siteText],
    [/\{\{\s*\(outputs\.retry_call\.body \?\? null\) \| toJson\s*\}\}/g, pass2Body],
    [/\{\{\s*\(outputs\.retry_call\.code \?\? null\) \| toJson\s*\}\}/g, pass2Code],
    [/\{\{\s*vars\.price_input_usd_per_million \| toJson\s*\}\}/g, '0.30'],
    [/\{\{\s*vars\.price_cache_hit_usd_per_million \| toJson\s*\}\}/g, '0.006'],
    [/\{\{\s*vars\.price_output_usd_per_million \| toJson\s*\}\}/g, '1.20'],
  ];
  const buildResultJs = renderPebble(buildResultRaw, map2);
  const fn2 = vm.runInNewContext(buildResultJs);
  const finalRes = typeof fn2 === 'function' ? fn2() : fn2;
  return { first, final: finalRes };
}

function makeCompletion(jsonObj, usage = { prompt_tokens: 1000, completion_tokens: 100, prompt_cache_hit_tokens: 0, prompt_cache_miss_tokens: 1000 }) {
  return JSON.stringify({
    choices: [{ finish_reason: 'stop', message: { content: JSON.stringify(jsonObj) } }],
    usage,
  });
}

const SAMPLE_SITE = `
## https://apexagency.example

Case Study: How we grew Nike's ROAS 310% in 90 days across paid search campaigns.
"Apex grew Nike's ROAS 310% in 90 days and scaled profitable customer acquisition."
We also provide local SEO services and paid search management for B2B companies and local dentists.
`;

test('Pass 1 valid case_study + Pass 2 type=none does NOT desync Nike opener with unanchored Pass-2 target_icp', () => {
  const pass1Body = makeCompletion({
    type: 'case_study',
    x: "grew Nike's ROAS 310% in 90 days",
    client_name: 'Nike',
    client_kind: 'company',
    evidence: "Apex grew Nike's ROAS 310% in 90 days",
    target_icp: 'enterprise footwear brands',
    ai_variable_1: 'growth solutions', // rejected: vague filler noun -> triggers retry
  });

  const pass2Body = makeCompletion({
    type: 'none',
    x: '',
    client_name: '',
    client_kind: '',
    evidence: '',
    target_icp: 'local dentists',
    ai_variable_1: 'local SEO services',
  });

  const { first, final } = runFlowEval({
    siteText: SAMPLE_SITE,
    pass1Code: 200,
    pass1Body,
    pass2Code: 200,
    pass2Body,
  });

  assert.equal(first.needs_retry, true);
  // Tuple coherence invariant: if Pass 2 abandoned the case study to 'none' with a different unanchored ICP,
  // final result MUST NOT pair Nike's case_study opener with 'local dentists' or leave research_json out of sync with personalization_source.
  const research = JSON.parse(final.research_json);
  assert.equal(final.ok, true);
  if (final.personalization_source === 'case_study') {
    assert.notEqual(final.target_icp, 'local dentists', 'Must not pair Nike case_study opener with unanchored local dentists ICP');
    assert.equal(research.type, 'case_study', 'research_json type must match personalization_source');
  } else {
    assert.equal(final.personalization_source, 'generic');
    assert.equal(final.personalization, 'I was just checking out your website and I had a quick question.');
    assert.equal(final.case_study_line, '');
    assert.equal(final.target_icp, 'local dentists');
    assert.equal(final.variable_1, 'local SEO services');
    assert.equal(research.type, 'none');
  }
});

test('Pass 2 HTTP 429 or timeout returns ok=false so s4 marks ERROR for conveyor retry instead of freezing fallbacks as OK', () => {
  const pass1Body = makeCompletion({
    type: 'case_study',
    x: "grew Nike's ROAS 999% in 90 days", // rejected: 999% not in site text
    client_name: 'Nike',
    client_kind: 'company',
    evidence: "Apex grew Nike's ROAS 310% in 90 days",
    target_icp: 'footwear brands',
    ai_variable_1: 'growth solutions', // rejected
  });

  const { first, final: final429 } = runFlowEval({
    siteText: SAMPLE_SITE,
    pass1Code: 200,
    pass1Body,
    pass2Code: 429,
    pass2Body: JSON.stringify({ error: { message: 'Rate limit reached' } }),
  });

  assert.equal(first.needs_retry, true);
  assert.equal(final429.ok, false, 'HTTP 429 on retry_call must set ok=false so conveyor retries later');
  assert.match(final429.error, /retry HTTP 429/);

  const { final: finalTimeout } = runFlowEval({
    siteText: SAMPLE_SITE,
    pass1Code: 200,
    pass1Body,
    pass2Code: null,
    pass2Body: null,
  });
  assert.equal(finalTimeout.ok, false, 'Timeout (code=null) on retry_call must set ok=false');
});

test('Pass 1 valid case_study + Pass 2 same-client Nike fix keeps coherent Nike tuple', () => {
  const pass1Body = makeCompletion({
    type: 'case_study',
    x: "grew Nike's ROAS 310% in 90 days",
    client_name: 'Nike',
    client_kind: 'company',
    evidence: "Apex grew Nike's ROAS 310% in 90 days",
    target_icp: 'enterprise footwear brands',
    ai_variable_1: 'growth solutions', // rejected
  });

  const pass2Body = makeCompletion({
    type: 'case_study',
    x: "grew Nike's ROAS 310% in 90 days",
    client_name: 'Nike',
    client_kind: 'company',
    evidence: "Apex grew Nike's ROAS 310% in 90 days",
    target_icp: 'enterprise footwear brands',
    ai_variable_1: 'paid search management',
  });

  const { final } = runFlowEval({
    siteText: SAMPLE_SITE,
    pass1Code: 200,
    pass1Body,
    pass2Code: 200,
    pass2Body,
  });

  assert.equal(final.ok, true);
  assert.equal(final.personalization_source, 'case_study');
  assert.equal(final.personalization, "I saw you grew Nike's ROAS 310% in 90 days, impressive.");
  assert.equal(final.target_icp, 'enterprise footwear brands');
  assert.equal(final.variable_1, 'paid search management');
});

test('Pass 1 clean hit skips retry and shared validator module exists without duplicate 230-line YAML blocks', async () => {
  assert.ok(fs.existsSync(VALIDATOR_PATH), 'scripts/personalize_validator.js must exist');
  const yamlText = fs.readFileSync(FLOW_PATH, 'utf8');
  const occurrences = (yamlText.match(/function weakCaseStudyReason/g) || []).length;
  assert.equal(occurrences, 1, `Expected weakCaseStudyReason defined once in YAML, found ${occurrences}`);

  const mod = await import('file:///' + VALIDATOR_PATH.replace(/\\/g, '/'));
  assert.equal(typeof mod.evaluatePass1, 'function');
  assert.equal(typeof mod.evaluatePass2, 'function');

  const pass1Body = makeCompletion({
    type: 'case_study',
    x: "grew Nike's ROAS 310% in 90 days",
    client_name: 'Nike',
    client_kind: 'company',
    evidence: "Apex grew Nike's ROAS 310% in 90 days",
    target_icp: 'enterprise footwear brands',
    ai_variable_1: 'paid search management',
  });

  const { first, final } = runFlowEval({
    siteText: SAMPLE_SITE,
    pass1Code: 200,
    pass1Body,
    pass2Code: null,
    pass2Body: null,
  });
  assert.equal(first.needs_retry, false);
  assert.equal(final.ok, true);
  assert.equal(final.cost_usd, 0.00042);
});

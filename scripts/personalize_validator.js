/* Shared deterministic 2-pass personalization evaluator for forestleads.tools/personalize_one_call.
 * Pure ES5-compatible JS so it runs identically inside Kestra GraalVM js.Eval and Node.js tests.
 * Note: keep spaces between adjacent braces (`} }`) so Kestra Pebble templates never misread them.
 */

var GENERIC_OPENER = 'I was just checking out your website and I had a quick question.';

function pvParseJson(s) {
  if (s === null || s === undefined) return null;
  if (typeof s === 'string') {
    try { return JSON.parse(s); } catch (e) { return null; }
  }
  return (typeof s === 'object') ? s : null;
}

var PV_QUOTES = ['"', "'", '`', '\u201c', '\u201d', '\u2018', '\u2019'];
function pvStripQuotes(s) {
  s = String(s || '').trim();
  var changed = true;
  while (changed && s.length >= 2) {
    changed = false;
    if (PV_QUOTES.indexOf(s.charAt(0)) >= 0 && PV_QUOTES.indexOf(s.charAt(s.length - 1)) >= 0) {
      s = s.slice(1, -1).trim();
      changed = true;
    }
  }
  return s;
}

function pvClean(s) {
  return pvStripQuotes(String(s || '').replace(/\s+/g, ' ').trim());
}

function pvIsEmptyish(s) {
  var t = String(s || '').toLowerCase().replace(/[\s.!?]+$/g, '').trim();
  return t === '' || t === 'empty box' || t === 'nothing' || t === 'n/a' || t === 'null' || t.indexOf('empty box') >= 0;
}

var PV_BANNED = [
  /\bxyz corp/i, /\bacme\b/i, /\b[Cc]lient A\b/, /\b[Cc]ompany A\b/, /\b[Cc]ompany X\b/, /\b[Cc]ompany Y\b/,
  /\ban unknown client\b/i, /\bblind works\b/i, /\babc corp/i, /\babc industry\b/i, /\b[Cc]lient B\b/
];
function pvIsBanned(s) {
  for (var i = 0; i < PV_BANNED.length; i++) {
    if (PV_BANNED[i].test(s)) return true;
  }
  return false;
}

function pvNormNum(t) {
  return String(t || '').toLowerCase().replace(/\u00d7/g, 'x')
    .replace(/(\d),(?=\d)/g, '$1').replace(/(\d),(?=\d)/g, '$1')
    .replace(/(\d)\s*(?:million|mil)\b/g, '$1m')
    .replace(/(\d)\s*(?:thousand)\b/g, '$1k')
    .replace(/(\d)\s*(?:billion)\b/g, '$1b')
    .replace(/(\d)\s+(%|x\b)/g, '$1$2')
    .replace(/\$/g, '');
}

function pvNumTokens(t) {
  var m = pvNormNum(t).match(/\d+(?:\.\d+)?(?:%|x|k|m|b)?(?![a-z0-9])/g);
  return m || [];
}

var PV_HARD_WEAK = [
  /\b(?:\d+\+?|over \d+|more than \d+|nearly \d+|almost \d+)\s*(?:years?|yrs?|decades?)\b/i,
  /\b(?:years?|decades?) of (?:experience|expertise|industry)/i,
  /\b(?:in business|in the industry|experience in)\b/i,
  /\bfirst in (?:my|your|his|her|their|the) family\b/i,
  /\bgraduat/i, /\bdegree\b/i, /\buniversity\b/i, /\bcollege\b/i,
  /\blaunched as\b/i, /\bfounded\b/i, /\bfounder[- ]led\b/i, /\bstarted (?:as|in|out)\b/i,
  /\bstarted\s+\S+(?:\s+\S+)?\s+in\s+(?:19|20)\d\d\b/i, /\bbegan as\b/i, /\bborn\b/i,
  /\b(?:google|bing|meta|hubspot|shopify|facebook)\b.{0,25}\b(?:certified|partner)\b/i
];
var PV_SOFT_WEAK = [
  /\bsince (?:19|20)\d\d\b/i,
  /\bover (?:a|the past|the last) decade\b/i,
  /\bcountries\b/i, /\bpassport\b/i, /\btravel/i, /\bvisited\b/i, /\blived in\b/i
];
var PV_OFFER_WEAK = [
  /\byou (?:offer|provide|specializ\w*|specialis\w*|deliver)\b/i,
  /\d\s*%\s*(?:less|more|cheaper)\b/i
];
var PV_AWARD_WORDS = /\b(?:winner|won|award|awards|awarded|award-winning|honou?r|recogni[sz]ed)\b/i;

function pvHasNamedThing(body) {
  var t = body.replace(/\b(?:across|throughout|around|based in)\s+[A-Z][A-Za-z.\-']*(?:\s+[A-Z][A-Za-z.\-']*)*/g, ' ');
  return /(?:^|[\s(])[A-Z][A-Za-z0-9&.\-']*/.test(t);
}

function pvHasScaleFigure(body) {
  var t = body.replace(/\bsince (?:19|20)\d\d\b/ig, ' ');
  return /(?:^|[\s(\$])\d[\d,.]*\+?[MKBmkb]?\s+[A-Za-z]/.test(t);
}

function isGenericAchievement(s) {
  var body = s.replace(/^I saw you/, '').replace(/, impressive\.$/, '');
  if (/\bfree\b/i.test(body)) return true;
  var hasDigit = /\d/.test(body);
  var hasProper = /(^|[\s(])[A-Z][A-Za-z]+/.test(body);
  if (hasDigit || hasProper) return false;
  return /\b(offer|offers|offering|offered|provide|provides|providing|specializ\w*|specialis\w*|services?|solutions?|help|helps|helping|focus\w*)\b/i.test(body);
}

function isWeakAchievement(s) {
  var body = s.replace(/^I saw you/, '').replace(/, impressive\.$/, '');
  var i;
  for (i = 0; i < PV_OFFER_WEAK.length; i++) {
    if (PV_OFFER_WEAK[i].test(s)) return true;
  }
  for (i = 0; i < PV_HARD_WEAK.length; i++) {
    if (PV_HARD_WEAK[i].test(body)) return true;
  }
  var hasAward = PV_AWARD_WORDS.test(body);
  var named = pvHasNamedThing(body);
  var scale = pvHasScaleFigure(body);
  for (i = 0; i < PV_SOFT_WEAK.length; i++) {
    if (PV_SOFT_WEAK[i].test(body) && !(named || scale)) return true;
  }
  if (hasAward && !named) return true;
  return false;
}

var PV_CS_FLUFF = [
  /\bstreamlin\w* (?:their )?online presence\b/i,
  /\bbetter functionality\b/i,
  /\bhigh-performing (?:digital )?platform\b/i,
  /\bprofessional website\b/i,
  /\bnew (?:user-focused )?(?:website|site)\b/i,
  /\bminimalistic logo\b/i,
  /\bpackaging design\b/i,
  /\boutperform competitors\b/i,
  /\bmassive jump in\b/i,
  /\bgain(?:ing)? (?:new|more) clients\b/i,
  /\bincreased? website traffic\b/i,
  /\btracked events\b/i,
  /\bthe solo lawyer\b/i
];
var PV_CS_NON_COMMERCIAL = /\b(?:cub scout|boy scout|girl scout|motorhome|wedding|bar mitzvah|childcare|daycare|pta\b|church youth)\b/i;

function pvEscapeRegExp(str) {
  return String(str || '').replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

function weakCaseStudyReason(line, client) {
  var body = line.replace(/^I saw you\s+/i, '').replace(/,?\s*impressive\.?$/i, '');
  if (PV_CS_NON_COMMERCIAL.test(line)) return 'non-commercial or personal client/project';
  for (var i = 0; i < PV_CS_FLUFF.length; i++) {
    if (PV_CS_FLUFF[i].test(body)) return 'vague case study fluff without concrete result';
  }
  var metricText = body;
  if (client) {
    metricText = metricText.replace(new RegExp(pvEscapeRegExp(client), 'ig'), ' ');
  }
  metricText = metricText.replace(/\b(?:19|20)\d\d\b/g, ' ');
  if (!/\d/.test(metricText)) return 'case study lacks a concrete quantified metric';
  if (/\b(?:revenue|sales)\b/i.test(metricText)) {
    var dm = metricText.match(/\$\s*(\d[\d,]*(?:\.\d+)?)(?!\s*[kmbKMB])/);
    if (dm) {
      var val = parseFloat(dm[1].replace(/,/g, ''));
      if (!isNaN(val) && val < 10000) return 'case study revenue figure too small ($' + dm[1] + ')';
    }
  }
  return '';
}

function pvAlnum(s) {
  return String(s || '').toLowerCase().replace(/[^a-z0-9]+/g, '');
}
function pvStripMdLinks(s) {
  return String(s || '').replace(/\[([^\]]+)\]\([^)]+\)/g, '$1');
}

var PV_SUFFIX = {inc: 1, llc: 1, co: 1, company: 1, corp: 1, corporation: 1, ltd: 1, limited: 1, the: 1, and: 1, of: 1};
function pvNameWords(n) {
  return String(n || '').toLowerCase()
    .replace(/[\u2018\u2019]/g, "'")
    .replace(/'s\b/g, '')
    .replace(/s'(?=\s|$)/g, 's')
    .replace(/[^a-z0-9 ]+/g, ' ')
    .split(/\s+/)
    .filter(function (w) { return w !== '' && PV_SUFFIX[w] !== 1; });
}

function pvWordsIn(text) {
  var o = {};
  String(text || '').toLowerCase()
    .replace(/[\u2018\u2019]/g, "'")
    .replace(/'s\b/g, '')
    .replace(/[^a-z0-9 ]+/g, ' ')
    .split(/\s+/)
    .forEach(function (w) { o[w] = true; });
  return o;
}

function pvNameIn(name, text) {
  var w = pvNameWords(name).filter(function (x) { return x.length >= 3; });
  if (w.length === 0) return false;
  return pvWordsIn(text)[w[0]] === true;
}

function pvSameClient(a, b) {
  var wa = pvNameWords(a).filter(function (x) { return x.length >= 3; });
  var wb = pvNameWords(b).filter(function (x) { return x.length >= 3; });
  if (wa.length === 0 || wb.length === 0) return false;
  return wa[0] === wb[0];
}

function weakVariable1Reason(cand) {
  if (cand === '' || pvIsEmptyish(cand)) return 'empty';
  if (pvIsBanned(cand)) return 'banned placeholder';
  if (cand.toLowerCase() === 'services') return 'bare generic services';
  if (cand.indexOf(',') >= 0) return 'contains comma list';
  if (cand.indexOf('<<') >= 0) return 'contains template marker';
  if (cand.split(/\s+/).length > 5) return 'too long (> 5 words)';
  if (/\b(?:solutions?|systems?|operating system|action plans?|customer acquisition)\b/i.test(cand)) return 'vague filler noun';
  return '';
}

function weakIcpReason(cand) {
  if (cand === '' || pvIsEmptyish(cand)) return 'empty';
  if (pvIsBanned(cand)) return 'banned placeholder';
  if (cand.indexOf(',') >= 0) return 'contains comma list';
  if (cand.indexOf('<<') >= 0) return 'contains template marker';
  if (cand.split(/\s+/).length > 5) return 'too long (> 5 words)';
  return '';
}

function pvScoreCandidate(o, siteText) {
  var siteNums = {};
  pvNumTokens(siteText).forEach(function (k) { siteNums[k] = true; });
  var siteAlnum = pvAlnum(pvStripMdLinks(siteText));
  var siteWords = pvWordsIn(siteText);

  function numbersInSite(line) {
    return pvNumTokens(line).every(function (k) { return siteNums[k] === true; });
  }
  function evidenceInSite(ev) {
    if (!ev) return false;
    var segs = pvStripMdLinks(ev).split(/\s*(?:\.\.\.|\u2026)\s*/).filter(function (seg) { return pvAlnum(seg).length >= 8; });
    if (segs.length === 0) return false;
    return segs.every(function (seg) { return siteAlnum.indexOf(pvAlnum(seg)) >= 0; });
  }
  function nameInSite(name) {
    var w = pvNameWords(name).filter(function (x) { return x.length >= 3; });
    if (w.length === 0) return false;
    return siteWords[w[0]] === true;
  }

  var icpCand = pvClean(typeof o.target_icp === 'string' ? o.target_icp : '')
    .replace(/^(?:a|an|the)\s+/i, '')
    .replace(/[\s.,;:!?]+$/g, '')
    .trim();
  var icpWhy = weakIcpReason(icpCand);

  var v1Cand = pvClean(typeof o.ai_variable_1 === 'string' ? o.ai_variable_1 : '')
    .replace(/^(?:a|an|the)\s+/i, '')
    .replace(/[\s.,;:!?]+$/g, '')
    .trim();
  var v1Why = weakVariable1Reason(v1Cand);

  var type = String(o.type || 'none');
  var x = pvClean(o.x);
  var client = pvClean(o.client_name);
  var kind = String(o.client_kind || '').toLowerCase();
  var ev = pvClean(o.evidence);
  var why = '';
  var line = '';

  if (type === 'none' || x === '' || pvIsEmptyish(x)) {
    why = 'model said none';
  } else if (type !== 'case_study' && type !== 'achievement') {
    why = 'bad type';
  } else {
    line = 'I saw you ' + x.replace(/^I saw you\s+/i, '').replace(/,?\s*impressive\.?$/i, '') + ', impressive.';
    if (ev === '' || !evidenceInSite(ev)) why = 'evidence quote not in site text';
    else if (pvIsBanned(line)) why = 'placeholder client';
    else if (!numbersInSite(line)) why = 'number not in site text';
    else if (type === 'case_study') {
      if (client === '' || pvIsBanned(client)) why = 'no client name';
      else if (kind === 'person') why = 'client is a person';
      else if (!nameInSite(client)) why = 'client name not in site text';
      else if (!pvNameIn(client, line)) why = 'client name not in line';
      else if (line.length > 110) why = 'too long (case study > 110)';
      else {
        var csWeak = weakCaseStudyReason(line, client);
        if (csWeak) why = csWeak;
      }
    } else {
      if (line.length > 120) why = 'too long (achievement > 120)';
      else if (isGenericAchievement(line)) why = 'generic achievement';
      else if (isWeakAchievement(line)) why = 'weak achievement';
    }
  }

  return {
    type: type,
    x: x,
    client: client,
    ev: ev,
    line: line,
    why: why,
    icpCand: icpCand,
    icpWhy: icpWhy,
    v1Cand: v1Cand,
    v1Why: v1Why
  };
}

function pvUsageCost(b, pIn, pHit, pOut) {
  if (!b || !b.usage) return { input_tokens: 0, output_tokens: 0, cost_usd: 0 };
  var inTok = Number(b.usage.prompt_tokens) || 0;
  var outTok = Number(b.usage.completion_tokens) || 0;
  var hit = Number(b.usage.prompt_cache_hit_tokens) || 0;
  var miss = Number(b.usage.prompt_cache_miss_tokens);
  if (isNaN(miss)) miss = inTok - hit;
  var cost = Math.round(((miss * pIn + hit * pHit + outTok * pOut) / 1000000) * 100000000) / 100000000;
  return { input_tokens: inTok, output_tokens: outTok, cost_usd: cost };
}

function evaluatePass1(cfg) {
  var hasSite = Boolean(cfg.hasSite);
  var siteText = String(cfg.siteText || '');
  var code = cfg.code;
  var b = pvParseJson(cfg.body);
  var pIn = Number(cfg.pIn) || 0.30;
  var pHit = Number(cfg.pHit) || 0.006;
  var pOut = Number(cfg.pOut) || 1.20;

  var res = {
    ok: false,
    needs_retry: false,
    reject_reason: '',
    rejected_line: '',
    first_raw_content: '',
    personalization: GENERIC_OPENER,
    personalization_source: 'generic',
    case_study_line: '',
    achievement_line: '',
    target_icp: 'businesses',
    variable_1: 'services',
    research_json: '',
    input_tokens: 0,
    output_tokens: 0,
    cost_usd: 0,
    error: ''
  };

  if (!hasSite) {
    res.error = 'site_text is empty, no call was made';
    return res;
  }
  if (code === null || code === undefined) {
    res.error = 'call: no response (task failed before or during the request: missing secret, timeout or connection error)';
    return res;
  }

  var u = pvUsageCost(b, pIn, pHit, pOut);
  res.input_tokens = u.input_tokens;
  res.output_tokens = u.output_tokens;
  res.cost_usd = u.cost_usd;

  if (code !== 200) {
    var m = (b && b.error && b.error.message) ? String(b.error.message).slice(0, 120) : '';
    res.error = 'call: HTTP ' + code + (m ? ': ' + m : '');
    return res;
  }
  var ch = (b && b.choices && b.choices.length) ? b.choices[0] : null;
  var txt = (ch && ch.message && typeof ch.message.content === 'string') ? ch.message.content : null;
  if (txt === null) {
    res.error = 'call: no content in reply';
    return res;
  }
  if (ch.finish_reason === 'length') {
    res.error = 'call: reply cut off at max_tokens';
    return res;
  }
  var cleanedTxt = txt.trim().replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/, '').trim();
  var o = pvParseJson(cleanedTxt);
  if (!o || typeof o !== 'object') {
    res.error = 'call: reply is not JSON';
    return res;
  }

  res.ok = true;
  res.first_raw_content = cleanedTxt;
  res.research_json = JSON.stringify(o);

  var sc = pvScoreCandidate(o, siteText);
  if (sc.icpWhy === '') res.target_icp = sc.icpCand;
  if (sc.v1Why === '') res.variable_1 = sc.v1Cand;
  if (sc.why === '') {
    res.personalization = sc.line;
    res.personalization_source = sc.type;
    if (sc.type === 'case_study') res.case_study_line = sc.line;
    else res.achievement_line = sc.line;
  }

  var reasons = [];
  if (sc.why !== '' && sc.why !== 'model said none') reasons.push('opener: ' + sc.why);
  if (sc.icpWhy !== '') reasons.push('target_icp: ' + sc.icpWhy + (sc.icpCand ? ' ("' + sc.icpCand + '")' : ''));
  if (sc.v1Why !== '') reasons.push('ai_variable_1: ' + sc.v1Why + (sc.v1Cand ? ' ("' + sc.v1Cand + '")' : ''));
  if (reasons.length > 0) {
    res.needs_retry = true;
    res.reject_reason = reasons.join('; ');
    res.rejected_line = sc.line.slice(0, 120);
    res.error = 'pass1 rejected: ' + res.reject_reason + (sc.line ? ' (model wrote: ' + sc.line.slice(0, 120) + ')' : '');
  }
  return res;
}

function evaluatePass2(first, cfg) {
  if (!first.needs_retry) {
    return {
      ok: first.ok,
      personalization: first.personalization,
      personalization_source: first.personalization_source,
      case_study_line: first.case_study_line,
      achievement_line: first.achievement_line,
      target_icp: first.target_icp,
      variable_1: first.variable_1,
      research_json: first.research_json,
      input_tokens: Number(first.input_tokens) || 0,
      output_tokens: Number(first.output_tokens) || 0,
      cost_usd: Number(first.cost_usd) || 0,
      error: String(first.error || '')
    };
  }

  var siteText = String(cfg.siteText || '');
  var code = cfg.code;
  var b = pvParseJson(cfg.body);
  var pIn = Number(cfg.pIn) || 0.30;
  var pHit = Number(cfg.pHit) || 0.006;
  var pOut = Number(cfg.pOut) || 1.20;

  var totalIn = Number(first.input_tokens) || 0;
  var totalOut = Number(first.output_tokens) || 0;
  var totalCost = Number(first.cost_usd) || 0;
  var u2 = pvUsageCost(b, pIn, pHit, pOut);
  totalIn += u2.input_tokens;
  totalOut += u2.output_tokens;
  totalCost = Math.round((totalCost + u2.cost_usd) * 100000000) / 100000000;

  function failRetry(reason) {
    return {
      ok: false,
      personalization: GENERIC_OPENER,
      personalization_source: 'generic',
      case_study_line: '',
      achievement_line: '',
      target_icp: 'businesses',
      variable_1: 'services',
      research_json: first.research_json || '',
      input_tokens: totalIn,
      output_tokens: totalOut,
      cost_usd: totalCost,
      error: (first.error ? first.error + '; ' : '') + reason
    };
  }

  if (code === null || code === undefined || code !== 200 || !b || !b.choices || !b.choices.length) {
    var msg = (b && b.error && b.error.message) ? ': ' + String(b.error.message).slice(0, 120) : '';
    return failRetry('retry HTTP ' + String(code) + msg);
  }
  var ch = b.choices[0];
  var txt = (ch && ch.message && typeof ch.message.content === 'string') ? ch.message.content : null;
  if (!txt || ch.finish_reason === 'length') {
    return failRetry('retry empty/cut off');
  }
  var o2 = pvParseJson(txt.trim().replace(/^```(?:json)?\s*/i, '').replace(/\s*```$/, '').trim());
  if (!o2 || typeof o2 !== 'object') {
    return failRetry('retry not JSON');
  }

  var o1 = pvParseJson(first.research_json) || {};
  var sc2 = pvScoreCandidate(o2, siteText);
  var retryNotes = [];

  var finalPers = GENERIC_OPENER;
  var finalSource = 'generic';
  var finalCs = '';
  var finalAch = '';
  var finalIcp = 'businesses';
  var finalV1 = 'services';
  var finalResearch = JSON.stringify(o2);

  if (sc2.why === '') {
    // Pass 2 produced a valid opener: anchor tuple cleanly to Pass 2
    finalPers = sc2.line;
    finalSource = sc2.type;
    finalCs = (sc2.type === 'case_study') ? sc2.line : '';
    finalAch = (sc2.type === 'achievement') ? sc2.line : '';
    var allowP1Carry = (sc2.type !== 'case_study') || pvSameClient(o1.client_name, sc2.client);
    finalIcp = (sc2.icpWhy === '') ? sc2.icpCand : (allowP1Carry ? first.target_icp : 'businesses');
    finalV1 = (sc2.v1Why === '') ? sc2.v1Cand : (allowP1Carry ? first.variable_1 : 'services');
    retryNotes.push('opener=' + sc2.type);
  } else {
    // Pass 2 opener was 'none' or rejected
    if (sc2.why === 'model said none') retryNotes.push('opener=none');
    else retryNotes.push('opener rejected: ' + sc2.why);

    if (first.personalization_source === 'case_study' && pvSameClient(o1.client_name, sc2.client)) {
      // Pass 2 stayed on the exact same case-study client while fixing ICP / variable_1
      finalPers = first.personalization;
      finalSource = 'case_study';
      finalCs = first.case_study_line;
      finalIcp = (sc2.icpWhy === '') ? sc2.icpCand : first.target_icp;
      finalV1 = (sc2.v1Why === '') ? sc2.v1Cand : first.variable_1;
      var mergedCs = {
        type: 'case_study',
        x: o1.x || '',
        client_name: o1.client_name || '',
        client_kind: o1.client_kind || 'company',
        evidence: o1.evidence || '',
        target_icp: finalIcp,
        ai_variable_1: finalV1
      };
      finalResearch = JSON.stringify(mergedCs);
    } else if (first.personalization_source === 'achievement') {
      // Website-level achievement is not client-anchored, so it composes cleanly with website-level ICP / variable_1
      finalPers = first.personalization;
      finalSource = 'achievement';
      finalAch = first.achievement_line;
      finalIcp = (sc2.icpWhy === '') ? sc2.icpCand : first.target_icp;
      finalV1 = (sc2.v1Why === '') ? sc2.v1Cand : first.variable_1;
      var mergedAch = {
        type: 'achievement',
        x: o1.x || '',
        client_name: '',
        client_kind: '',
        evidence: o1.evidence || '',
        target_icp: finalIcp,
        ai_variable_1: finalV1
      };
      finalResearch = JSON.stringify(mergedAch);
    } else {
      // Either Pass 1 had no valid opener OR Pass 1 had a client-anchored case_study that Pass 2 abandoned (e.g. type='none'):
      // drop the abandoned case study to generic so opener, target_icp, variable_1, and research_json stay 100% coherent!
      finalPers = GENERIC_OPENER;
      finalSource = 'generic';
      finalCs = '';
      finalAch = '';
      finalIcp = (sc2.icpWhy === '') ? sc2.icpCand : 'businesses';
      finalV1 = (sc2.v1Why === '') ? sc2.v1Cand : 'services';
      finalResearch = JSON.stringify(o2);
    }
  }

  if (sc2.icpWhy !== '') retryNotes.push('icp fallback (' + sc2.icpWhy + ')');
  if (sc2.v1Why !== '') retryNotes.push('v1 fallback (' + sc2.v1Why + ')');

  return {
    ok: true,
    personalization: finalPers,
    personalization_source: finalSource,
    case_study_line: finalCs,
    achievement_line: finalAch,
    target_icp: finalIcp,
    variable_1: finalV1,
    research_json: finalResearch,
    input_tokens: totalIn,
    output_tokens: totalOut,
    cost_usd: totalCost,
    error: (first.error ? first.error + '; ' : '') + 'retry: ' + retryNotes.join(', ')
  };
}

function evaluatePersonalizationPasses(params) {
  var p1 = evaluatePass1({
    hasSite: String(params.siteText || '').trim() !== '',
    siteText: params.siteText,
    code: params.pass1Code,
    body: params.pass1Body,
    pIn: params.pIn,
    pHit: params.pHit,
    pOut: params.pOut
  });
  var p2 = evaluatePass2(p1, {
    siteText: params.siteText,
    code: params.pass2Code,
    body: params.pass2Body,
    pIn: params.pIn,
    pHit: params.pHit,
    pOut: params.pOut
  });
  return { first: p1, final: p2 };
}

if (typeof exports !== 'undefined') {
  exports.GENERIC_OPENER = GENERIC_OPENER;
  exports.weakCaseStudyReason = weakCaseStudyReason;
  exports.weakVariable1Reason = weakVariable1Reason;
  exports.weakIcpReason = weakIcpReason;
  exports.evaluatePass1 = evaluatePass1;
  exports.evaluatePass2 = evaluatePass2;
  exports.evaluatePersonalizationPasses = evaluatePersonalizationPasses;
}

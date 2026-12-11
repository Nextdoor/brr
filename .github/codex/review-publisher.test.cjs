const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {test} = require('node:test');

// Execute the actual embedded publisher without network access or credentials.
const workflow = fs.readFileSync(path.join(__dirname, '../workflows/codex-pr-review.yml'), 'utf8');
const source = workflow.split('            - name: Publish review\n')[1]
    .split('                  script: |\n')[1]
    .split('\n').map(line => line.replace(/^ {22}/, '')).join('\n');
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
const publish = new AsyncFunction('github', 'context', 'core', 'process', 'require', source);

async function run({live = {}, existing = [], findings, invalidLine = false,
    mergeBase = 'merge-base-sha', rawReview, inlineUpdateStatus, inlineCreateStatus,
    summaryUpdateStatus, summaryCreateStatus, summaries, compareStatus} = {}) {
    const calls = [];
    let fetchCount = 0;
    const base = {ref: 'main', sha: 'base-sha'};
    const finding = {
        finding_id: 'duplicate-review', path: 'src/lib.rs', line: 10,
        severity: 'warning', body: 'A concrete risk and suggested fix.',
    };
    const github = {
        rest: {
            repos: {compareCommits: async () => {
                if (compareStatus) throw {status: compareStatus};
                return {data: {merge_base_commit: {sha: mergeBase}}};
            }},
            pulls: {
                get: async () => ({data: {
                    head: {sha: 'head-sha'}, base, state: 'open', draft: false,
                    ...(typeof live === 'function' ? live(fetchCount++) : live),
                }}),
                listReviewComments: 'inline',
                updateReviewComment: async comment => {
                    if (inlineUpdateStatus) throw {status: inlineUpdateStatus, message: 'Update failed'};
                    calls.push({kind: 'inline-update', ...comment});
                },
                createReviewComment: async comment => {
                    if (inlineCreateStatus) throw {status: inlineCreateStatus, message: 'Create failed'};
                    if (invalidLine) throw {status: 422, message: 'Line is outside diff'};
                    calls.push({kind: 'inline', ...comment});
                    return {data: {...comment, id: 100 + calls.length, user: {login: 'github-actions[bot]'}}};
                },
            },
            issues: {
                listComments: 'summary',
                updateComment: async comment => {
                    if (summaryUpdateStatus) throw {status: summaryUpdateStatus};
                    calls.push({kind: 'update', ...comment});
                },
                createComment: async comment => {
                    if (summaryCreateStatus) throw {status: summaryCreateStatus};
                    calls.push({kind: 'create', ...comment});
                },
            },
        },
        paginate: async kind => kind === 'inline' ? existing.map(c => ({...c})) : summaries ?? [{
            id: 50, user: {login: 'github-actions[bot]'}, body: '<!-- brr-codex-review -->old',
        }],
    };
    await publish(github, {
        repo: {owner: 'owner', repo: 'repo'}, runId: 1,
        payload: {pull_request: {number: 2, head: {sha: 'head-sha'}, base}},
    }, {info() {}, warning() {}}, {env: {
        REVIEW_FILE: '/downloaded/review.json',
        GITHUB_SERVER_URL: 'https://github.com',
        REVIEW_MERGE_BASE: 'merge-base-sha',
    }}, name => {
        assert.equal(name, 'node:fs');
        return {readFileSync: file => {
            assert.equal(file, '/downloaded/review.json');
            return rawReview ?? JSON.stringify({summary: 'Review summary', comments: findings || [finding]});
        }};
    });
    return calls;
}

const previous = {
    id: 30, user: {login: 'github-actions[bot]'}, path: 'src/lib.rs', line: 10,
    body: '<!-- brr-codex-inline -->\n<!-- finding-id: duplicate-review -->\n**warning**: Earlier wording.',
};

test('publishes an inline finding and updates the existing summary', async () => {
    assert.deepEqual((await run()).map(c => c.kind), ['inline', 'update']);
});

for (const [name, live] of Object.entries({
    'head changed': {head: {sha: 'new-head'}},
    'base retargeted': {base: {ref: 'release', sha: 'base-sha'}},
    'closed PR': {state: 'closed'},
    'draft PR': {draft: true},
})) {
    test(`does not publish when ${name}`, async () => {
        assert.deepEqual(await run({live}), []);
    });
}

test('rephrased findings reuse their ID while distinct issues at the same line are posted', async () => {
    const repeated = {
        finding_id: 'duplicate-review', path: previous.path, line: previous.line,
        severity: 'warning', body: 'Rephrased explanation of the same issue.',
    };
    const distinct = {...repeated, finding_id: 'different-cause', body: 'A separate issue.'};
    const calls = await run({existing: [previous], findings: [repeated, distinct, distinct]});
    assert.deepEqual(calls.map(c => c.kind), ['inline-update', 'inline', 'update']);
    assert.match(calls[1].body, /finding-id: different-cause/);
});

test('recognizes comments published before finding IDs were introduced', async () => {
    const legacy = {...previous, body: '<!-- brr-codex-inline -->\n**warning**: Older wording.'};
    assert.deepEqual((await run({existing: [legacy], findings: [{
        finding_id: 'existing-30', path: legacy.path, line: legacy.line,
        severity: 'warning', body: 'Rephrased legacy finding.',
    }]})).map(c => c.kind), ['inline-update', 'update']);
});

test('human comments cannot suppress Codex findings', async () => {
    const human = {...previous, user: {login: 'human'}};
    assert.deepEqual((await run({existing: [human]})).map(c => c.kind), ['inline', 'update']);
});

test('still publishes the summary when an inline location is invalid', async () => {
    assert.deepEqual((await run({invalidLine: true})).map(c => c.kind), ['update']);
});

test('rejects malformed output before publishing', async () => {
    await assert.rejects(run({findings: [{finding_id: 'bad --> marker'}]}), /Invalid Codex inline comment/);
});

test('publishes after a base push that leaves the reviewed diff unchanged', async () => {
    const live = {base: {ref: 'main', sha: 'new-base'}};
    assert.deepEqual((await run({live})).map(c => c.kind), ['inline', 'update']);
});

test('rejects a base push that changes the merge base and reviewed diff', async () => {
    const live = {base: {ref: 'main', sha: 'rewritten-base'}};
    assert.deepEqual(await run({live, mergeBase: 'different-merge-base'}), []);
});

test('does not overwrite the summary when the PR changes during inline publication', async () => {
    const live = count => count < 2 ? {} : {head: {sha: 'new-head'}};
    assert.deepEqual((await run({live})).map(c => c.kind), ['inline']);
});

test('does not post inline findings when the PR changes during pagination', async () => {
    const live = count => count === 0 ? {} : {head: {sha: 'new-head'}};
    assert.deepEqual(await run({live}), []);
});

test('accepts schema-valid supplementary Unicode at the inline body limit', async () => {
    const findings = [{finding_id: 'unicode-boundary', path: 'src/lib.rs', line: 10,
        severity: 'warning', body: '😀'.repeat(1000)}];
    assert.deepEqual((await run({findings})).map(c => c.kind), ['inline', 'update']);
    findings[0].body += '😀';
    await assert.rejects(run({findings}), /Invalid Codex inline comment/);
});

test('a marker quoted in an explanation cannot suppress a distinct finding', async () => {
    const quoted = {...previous, body: previous.body + '\nExample: <!-- finding-id: distinct-issue -->'};
    const findings = [{finding_id: 'distinct-issue', path: quoted.path, line: quoted.line,
        severity: 'warning', body: 'An unrelated issue at the same location.'}];
    assert.deepEqual((await run({existing: [quoted], findings})).map(c => c.kind), ['inline', 'update']);
});

test('legacy ID fallback is not used when generated metadata is present', async () => {
    const findings = [{finding_id: 'existing-30', path: previous.path, line: previous.line,
        severity: 'warning', body: 'A distinct finding whose ID resembles a legacy ID.'}];
    assert.deepEqual((await run({existing: [previous], findings})).map(c => c.kind), ['inline', 'update']);
});

test('preparation leaves a PR-controlled context symlink untouched', async () => {
    const os = require('node:os');
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'codex-context-test-'));
    const checkout = path.join(root, 'checkout');
    const runnerTemp = path.join(root, 'runner-temp');
    fs.mkdirSync(checkout);
    fs.mkdirSync(runnerTemp);
    const target = path.join(root, 'runner-file');
    fs.writeFileSync(target, 'preserve me');
    fs.symlinkSync(target, path.join(checkout, '.codex-pr-context.json'));
    const prepareSource = workflow.split('            - name: Prepare review context\n')[1]
        .split('                  script: |\n')[1].split('            - name: Review PR\n')[0]
        .split('\n').map(line => line.replace(/^ {22}/, '')).join('\n');
    const prepare = new AsyncFunction('require', 'context', 'exec', 'core', 'github', 'process', prepareSource);
    const outputs = {};
    // Map checkout-relative filesystem accesses without changing the test process cwd.
    const resolve = file => path.isAbsolute(file) ? file : path.join(checkout, file);
    const localFs = {...fs,
        copyFileSync: (_source, destination) => fs.writeFileSync(destination, '{}'),
        writeFileSync: (file, ...args) => fs.writeFileSync(resolve(file), ...args),
    };
    try {
        await prepare(name => name === 'node:fs' ? localFs : require(name), {
            repo: {owner: 'owner', repo: 'repo'},
            payload: {pull_request: {number: 1, title: 'Title', body: 'Body',
                head: {sha: 'head'}, base: {sha: 'base'}}},
        }, {exec: async () => {}, getExecOutput: async () => ({stdout: 'merge-base\n'})}, {
            setOutput: (name, value) => {outputs[name] = value;},
        }, {paginate: async () => [], rest: {pulls: {listReviewComments: 'comments'}}}, {
            env: {RUNNER_TEMP: runnerTemp, GITHUB_WORKSPACE: checkout},
        });
        const config = fs.readFileSync(path.join(outputs['codex-home'], 'config.toml'), 'utf8');
        assert.ok(outputs['codex-home'].startsWith(runnerTemp + path.sep));
        assert.match(config, /hooks = false/);
        assert.ok(config.includes(`[projects.${JSON.stringify(checkout)}]`));
        assert.match(config, /trust_level = "untrusted"/);
        assert.equal(fs.readFileSync(target, 'utf8'), 'preserve me');
        assert.ok(outputs['context-path'].startsWith(runnerTemp + path.sep));
        assert.equal(JSON.parse(fs.readFileSync(outputs['context-path'], 'utf8')).title, 'Title');
    } finally {
        fs.rmSync(root, {recursive: true, force: true});
    }
});

for (const [from, to] of [['warning', 'blocker'], ['blocker', 'warning']]) {
    test(`updates a repeated finding from ${from} to ${to} without duplicating it`, async () => {
        const existing = [{...previous, body: previous.body.replace('**warning**:', `**${from}**:`)}];
        const findings = [{finding_id: 'duplicate-review', path: previous.path, line: previous.line,
            severity: to, body: 'Revised severity with supporting evidence.'}];
        const calls = await run({existing, findings: [...findings, ...findings]});
        assert.deepEqual(calls.map(c => c.kind), ['inline-update', 'update']);
        assert.equal(calls[0].comment_id, previous.id);
        assert.ok(calls[0].body.includes(`**${to}**: Revised severity`));
    });
}

test('does not update inline severity after the PR becomes stale', async () => {
    const live = count => count === 0 ? {} : {head: {sha: 'new-head'}};
    const findings = [{finding_id: 'duplicate-review', path: previous.path, line: previous.line,
        severity: 'blocker', body: 'Upgraded finding.'}];
    assert.deepEqual(await run({existing: [previous], findings, live}), []);
});

test('upgrades a legacy warning and adds finding metadata in place', async () => {
    const legacy = {...previous, body: '<!-- brr-codex-inline -->\n**warning**: Legacy warning.'};
    const findings = [{finding_id: 'existing-30', path: previous.path, line: previous.line,
        severity: 'blocker', body: 'Upgraded finding.'}];
    const calls = await run({existing: [legacy], findings});
    assert.deepEqual(calls.map(c => c.kind), ['inline-update', 'update']);
    assert.equal(calls[0].comment_id, legacy.id);
    assert.match(calls[0].body, /<!-- finding-id: existing-30 -->/);
});

const upgradedFinding = {
    finding_id: 'duplicate-review', path: previous.path, line: previous.line,
    severity: 'blocker', body: 'Upgraded finding.',
};

test('recreates a deleted inline comment and still publishes the summary', async () => {
    const calls = await run({existing: [previous], findings: [upgradedFinding], inlineUpdateStatus: 404});
    assert.deepEqual(calls.map(c => c.kind), ['inline', 'update']);
    assert.match(calls[0].body, /\*\*blocker\*\*/);
});

test('a rejected inline update does not prevent summary publication', async () => {
    const calls = await run({existing: [previous], findings: [upgradedFinding], inlineUpdateStatus: 422});
    assert.deepEqual(calls.map(c => c.kind), ['update']);
    assert.match(calls[0].body, /1 could not be published/);
});

test('a deleted comment whose location is no longer valid still leaves a summary', async () => {
    const calls = await run({existing: [previous], findings: [upgradedFinding],
        inlineUpdateStatus: 404, inlineCreateStatus: 422});
    assert.deepEqual(calls.map(c => c.kind), ['update']);
    assert.match(calls[0].body, /1 could not be published/);
});

test('rechecks freshness before replacing a deleted inline comment', async () => {
    const live = count => count < 2 ? {} : {head: {sha: 'changed'}};
    assert.deepEqual(await run({existing: [previous], findings: [upgradedFinding],
        inlineUpdateStatus: 404, live}), []);
});

test('recreates a summary deleted since pagination', async () => {
    const calls = await run({findings: [], summaryUpdateStatus: 404});
    assert.deepEqual(calls.map(c => c.kind), ['create']);
});

test('does not recreate a deleted summary after the PR changes', async () => {
    const live = count => count < 2 ? {} : {head: {sha: 'changed'}};
    assert.deepEqual(await run({findings: [], summaryUpdateStatus: 404, live}), []);
});

test('creates the first summary even when there are no findings', async () => {
    assert.deepEqual((await run({findings: [], summaries: []})).map(c => c.kind), ['create']);
});

for (const status of [403, 429, 500]) {
    test(`does not conceal a ${status} during inline update`, async () => {
        await assert.rejects(run({existing: [previous], findings: [upgradedFinding],
            inlineUpdateStatus: status}), error => error.status === status);
    });
    test(`does not conceal a ${status} during summary update`, async () => {
        await assert.rejects(run({findings: [], summaryUpdateStatus: status}), error => error.status === status);
    });
}

test('failed base comparison cannot publish an unverified review', async () => {
    await assert.rejects(run({live: {base: {ref: 'main', sha: 'changed'}}, compareStatus: 404}),
        error => error.status === 404);
});

test('file handoff accepts valid JSON larger than a Linux environment entry', async () => {
    const rawReview = JSON.stringify({summary: 'No blockers.', comments: []}) + ' '.repeat(200 * 1024);
    assert.deepEqual((await run({rawReview})).map(c => c.kind), ['update']);
});

for (const rawReview of ['null', '{}', '{"summary":"okay","comments":[null]}', 'not JSON']) {
    test(`rejects malformed review file: ${rawReview}`, async () => {
        await assert.rejects(run({rawReview}));
    });
}

function cancellationGroup({head = 'head', baseRef = 'main', baseSha = 'base',
    action = 'synchronize', baseEdited = false} = {}) {
    const template = workflow.match(/^    group: (.+)$/m)[1];
    const github = {event: {action, pull_request: {number: 1, head: {sha: head},
        base: {ref: baseRef, sha: baseSha}}, changes: baseEdited ? {base: {}} : {}}};
    // The group uses simple GitHub expressions that also have JavaScript semantics.
    return template.replace(/\$\{\{ (.*?) \}\}/g,
        (_, expression) => new Function('github', `return (${expression})`)(github));
}

test('old reruns and metadata edits cannot cancel the current revision', () => {
    const current = cancellationGroup();
    assert.notEqual(cancellationGroup({head: 'older-head'}), current);
    assert.notEqual(cancellationGroup({baseRef: 'release'}), current);
    assert.notEqual(cancellationGroup({baseSha: 'older-base'}), current);
    assert.notEqual(cancellationGroup({action: 'edited'}), current);
    assert.equal(cancellationGroup({action: 'reopened'}), current);
    assert.equal(cancellationGroup({action: 'edited', baseEdited: true}), current);
});

test('publishers queue by PR across all revisions without evicting current work', () => {
    const publisherJob = workflow.split('    post-review:\n')[1];
    const template = publisherJob.match(/^            group: (.+)$/m)[1];
    assert.match(publisherJob, /^            cancel-in-progress: false$/m);
    assert.match(publisherJob, /^            queue: max$/m);
    function group({number = 1, head = 'head', ref = 'main', sha = 'base', mergeBase = 'merge-base'} = {}) {
        const github = {event: {pull_request: {number, head: {sha: head}, base: {ref, sha}}}};
        const needs = {review: {outputs: {'merge-base': mergeBase}}};
        return template.replace(/\$\{\{ (.*?) \}\}/g, (_, expression) =>
            new Function('github', 'needs', `return (${expression.replace('outputs.merge-base', "outputs['merge-base']")})`)(github, needs));
    }
    assert.equal(group({sha: 'advanced-base'}), group());
    assert.equal(group({head: 'new-head'}), group());
    assert.equal(group({ref: 'release'}), group());
    assert.equal(group({mergeBase: 'new-merge-base'}), group());
    assert.notEqual(group({number: 2}), group());
    assert.notEqual(group(), cancellationGroup());
});


test('unchanged inline output is a no-op on publisher-only reruns', async () => {
    const existing = [{...previous, body: previous.body.replace('Earlier wording.', 'A concrete risk and suggested fix.')}];
    assert.deepEqual((await run({existing})).map(c => c.kind), ['update']);
});

test('a human-authored summary marker cannot cause a human comment to be overwritten', async () => {
    const summaries = [{id: 20, user: {login: 'human'}, body: '<!-- brr-codex-review -->'}];
    assert.deepEqual((await run({findings: [], summaries})).map(c => c.kind), ['create']);
});

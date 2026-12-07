'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

test('Node-RED catalog can read each jobs palette color', () => {
  const html = fs.readFileSync(path.join(__dirname, '../../nodes/jobs.html'), 'utf8');
  for (const type of ['queue', 'schedule', 'cancel', 'worker', 'ack', 'inspect']) {
    assert.match(html, new RegExp(`registerType\\("redkern-jobs-${type}", \\{\\s*category: [^,]+,\\s*color: "#DCC3A1"`));
  }
});

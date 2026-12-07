'use strict';

// Every requirement ID of the TZ must be referenced by code or tests.

const fs = require('node:fs');
const path = require('node:path');

const REQUIREMENTS = [
  'JOB-Q-1', 'JOB-Q-2', 'JOB-Q-3', 'JOB-Q-4', 'JOB-Q-5',
  'JOB-SCH-1', 'JOB-SCH-2', 'JOB-SCH-3', 'JOB-SCH-4', 'JOB-SCH-5', 'JOB-SCH-6',
  'JOB-WRK-1', 'JOB-WRK-2', 'JOB-WRK-3', 'JOB-WRK-4', 'JOB-WRK-5', 'JOB-WRK-6', 'JOB-WRK-7',
  'JOB-INT-1', 'JOB-INT-2', 'JOB-INT-3',
  'JOB-UI-1', 'JOB-UI-2', 'JOB-UI-3',
  'JOB-CTL-1', 'JOB-CTL-2',
  'JOB-MET-1', 'JOB-MET-2', 'JOB-MET-3',
  'JOB-NFR-1', 'JOB-NFR-2', 'JOB-NFR-3', 'JOB-NR-1'
];

const root = path.join(__dirname, '..');
const files = [];
(function walk(dir) {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    if (entry.name === 'node_modules' || entry.name.startsWith('.git')) continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) walk(full);
    else if (/\.(js|html|md|yaml|json)$/.test(entry.name) && entry.name !== 'check-req-ids.js') files.push(full);
  }
})(root);

const text = files.map((file) => fs.readFileSync(file, 'utf8')).join('\n');
const missing = REQUIREMENTS.filter((id) => !text.includes(id));
if (missing.length) {
  console.error(`Requirements without a reference: ${missing.join(', ')}`);
  process.exit(1);
}
console.log(`All ${REQUIREMENTS.length} requirement IDs are referenced.`);

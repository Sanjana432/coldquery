const field = (id) => document.getElementById(id);
const form = field('scan');
const report = field('report');
const status = field('status');
const start = field('start');
const end = field('end');
const layout = field('layout');
const compare = form.querySelector('button');
const fmt = new Intl.NumberFormat('en');
let dataset;

function make(tag, text, kind) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (kind) node.className = kind;
  return node;
}

function busy(value) {
  compare.disabled = value;
  report.setAttribute('aria-busy', String(value));
}

function message(text, error = false) {
  status.textContent = text;
  status.dataset.error = String(error);
}

function card(title, value, caption) {
  const article = make('article', undefined, 'metric');
  article.append(make('span', title), make('strong', value), make('small', caption));
  return article;
}

function graphCell(group, scan) {
  const row = make('td');
  const track = make('div', undefined, 'track');
  track.setAttribute('aria-hidden', 'true');
  const range = dataset.minuteEnd - dataset.minuteStart;
  const x = (minute) => Math.max(0, Math.min(100, 100 * (minute - dataset.minuteStart) / range));
  const interval = make('i');
  interval.style.left = x(scan.start) + '%';
  interval.style.width = (x(scan.end) - x(scan.start)) + '%';
  track.append(interval);
  if (group.minMinute !== null && group.maxMinute !== null) {
    const bar = make('span', undefined, group.scan ? '' : 'skipped');
    bar.style.left = x(group.minMinute) + '%';
    bar.style.width = (x(group.maxMinute + 1) - x(group.minMinute)) + '%';
    track.append(bar);
  }
  row.append(track);
  return row;
}

function render(scan) {
  field('metrics').replaceChildren(
    card('Full scan', fmt.format(scan.full.groupsRead) + ' groups', fmt.format(scan.full.rowsRead) + ' rows read'),
    card('Pruned scan', fmt.format(scan.pruned.groupsRead) + ' groups', fmt.format(scan.pruned.rowsRead) + ' rows read'),
    card('Matching rows', fmt.format(scan.pruned.matches), fmt.format(scan.pruned.energyWh) + ' Wh total'),
  );
  field('groups').replaceChildren(...scan.groups.map((group) => {
    const row = make('tr');
    const label = make('th', String(group.index + 1).padStart(2, '0'));
    label.scope = 'row';
    const known = group.minMinute !== null && group.maxMinute !== null;
    const range = known ? group.minMinute + ' to ' + group.maxMinute : 'Unavailable';
    const reason = group.scan
      ? (known ? 'Read · possible match' : 'Read · missing minute bounds')
      : group.skipReason === 'site' ? 'Skip · site bounds' : 'Skip · minute bounds';
    row.append(label, make('td', range), graphCell(group, scan), make('td', fmt.format(group.rows)),
      make('td', reason, group.scan ? 'decision read' : 'decision'));
    return row;
  }));
  report.hidden = false;
  const skipped = scan.full.groupsRead - scan.pruned.groupsRead;
  message(scan.equal
    ? 'Both scans returned the same count and energy. ' + skipped + ' groups skipped.'
    : 'The scan results differ. Inspect both scans before using the aggregate.', !scan.equal);
}

async function fetchReport(url) {
  const response = await fetch(url);
  const body = await response.json();
  if (!response.ok) throw new Error(body.error || 'Unable to run the scan.');
  return body;
}

async function run() {
  if (!dataset || compare.disabled) return;
  if (start.valueAsNumber >= end.valueAsNumber) {
    message('The end must be after the start minute.', true);
    return;
  }
  busy(true);
  message('Comparing the two scans…');
  try {
    const params = new URLSearchParams({ layout: layout.value, start: start.value, end: end.value });
    if (field('site').value) params.set('site', field('site').value);
    render(await fetchReport('/api/compare?' + params));
  } catch (error) {
    message(error.message + (report.hidden ? '' : ' Showing the previous scan.'), true);
  } finally {
    busy(false);
  }
}

async function load() {
  busy(true);
  try {
    dataset = await fetchReport('/api/dataset');
    start.min = dataset.minuteStart;
    start.max = dataset.minuteEnd - 1;
    end.min = dataset.minuteStart + 1;
    end.max = dataset.minuteEnd;
    start.value = dataset.defaultStart;
    end.value = dataset.defaultEnd;
  } catch (error) {
    message(error.message, true);
  } finally {
    busy(false);
  }
  if (dataset) run();
}

form.addEventListener('submit', (event) => {
  event.preventDefault();
  run();
});
load();

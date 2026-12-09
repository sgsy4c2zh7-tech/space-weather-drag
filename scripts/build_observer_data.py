"""Build compact active-satellite OMM catalogs from the existing CelesTrak cache."""
import argparse
import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIELDS = ('OBJECT_NAME', 'NORAD_CAT_ID', 'EPOCH', 'MEAN_MOTION', 'ECCENTRICITY',
          'INCLINATION', 'RA_OF_ASC_NODE', 'ARG_OF_PERICENTER', 'MEAN_ANOMALY',
          'BSTAR', 'MEAN_MOTION_DOT', 'MEAN_MOTION_DDOT')
NUMERIC = FIELDS[3:]

def build(rows):
    latest = {}
    for row in rows:
        try:
            item = {k: row[k] for k in FIELDS}
            item['NORAD_CAT_ID'] = int(item['NORAD_CAT_ID'])
            item['OBJECT_NAME'] = str(item['OBJECT_NAME'])
            epoch = datetime.fromisoformat(str(item['EPOCH']).replace('Z', '+00:00'))
            epoch = epoch.replace(tzinfo=timezone.utc) if epoch.tzinfo is None else epoch.astimezone(timezone.utc)
            item['EPOCH'] = epoch.isoformat().replace('+00:00','Z')
            for k in NUMERIC:
                item[k] = float(item[k])
            if not all(math.isfinite(item[k]) for k in NUMERIC):
                continue
            n, e = item['MEAN_MOTION'], item['ECCENTRICITY']
            if n <= 0 or not 0 <= e < 1 or not 0 <= item['INCLINATION'] <= 180:
                continue
            if item['NORAD_CAT_ID'] <= 0:
                continue
            prev = latest.get(item['NORAD_CAT_ID'])
            if prev is None or epoch > prev[0]:
                latest[item['NORAD_CAT_ID']] = epoch, item
        except (KeyError, ValueError, TypeError, OverflowError):
            continue
    groups = {'geo': [], 'leo': []}
    for _, item in latest.values():
        n, e = item['MEAN_MOTION'], item['ECCENTRICITY']
        a = (398600.4418 / (n * 2 * math.pi / 86400)**2)**(1/3)
        perigee, apogee = a*(1-e)-6378.137, a*(1+e)-6378.137
        # Broad near-geosynchronous band; inclined geosynchronous orbits included.
        group = 'geo' if .9 <= n <= 1.1 and e <= .1 else 'leo' if perigee >= 0 and apogee <= 2000 else None
        if group:
            groups[group].append([item[k] for k in FIELDS])
    for items in groups.values():
        items.sort(key=lambda r: (r[0].casefold(), r[1]))
    return groups

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--catalog-dir', type=Path, default=ROOT/'docs/data/catalog')
    p.add_argument('--output', type=Path, default=ROOT/'docs/data/observer')
    args = p.parse_args()
    candidates = sorted((x for x in args.catalog_dir.glob('active_gp_*.json') if re.fullmatch(r'active_gp_\d{4}-\d{2}-\d{2}T\d{4}Z\.json', x.name)), reverse=True)
    if not candidates:
        raise SystemExit('No active GP cache found; run the existing catalog workflow first.')
    source = candidates[0]
    rows = json.loads(source.read_text(encoding='utf-8'))
    if not isinstance(rows,list) or not rows:
        raise SystemExit('Invalid GP cache')
    groups = build(rows)
    if not all(groups.values()):
        raise SystemExit('Unexpected empty orbit group; existing output preserved.')
    stamp = datetime.strptime(source.stem.removeprefix('active_gp_'), '%Y-%m-%dT%H%MZ').replace(tzinfo=timezone.utc).isoformat().replace('+00:00','Z')
    args.output.mkdir(parents=True, exist_ok=True)
    for group, items in groups.items():
        out = args.output/f'active_{group}.json'
        data = {'schema':1, 'source':'CelesTrak GROUP=active', 'snapshot_utc':stamp, 'fields':FIELDS, 'rows':items}
        temp = out.with_suffix('.tmp')
        temp.write_text(json.dumps(data,ensure_ascii=False,separators=(',',':'),allow_nan=False),encoding='utf-8')
        temp.replace(out)
        print(f'{out}: {len(items):,} satellites, {out.stat().st_size:,} bytes')

if __name__ == '__main__':
    main()

"""R2 sync via the S3 API (boto3). Bucket layout:

  serve/            browser files (hashed names) + serve/manifest.json   <- the Worker serves only this prefix
  agg/              per-month intermediates (small; pulled down before every build)
  raw/              per-day raw API copies (the immutable lake; only re-downloaded to reprocess history)

  python r2.py down-agg           # before build: fetch every agg/ month not on disk
  python r2.py up-agg YYYY-MM ... # after aggregate: push the months that changed
  python r2.py up-raw YYYY-MM ... # push raw day files for those months
  python r2.py publish            # upload work/out (data first, manifest last), prune serve/ files no manifest references
"""
import json
import os
import sys

import boto3
from botocore.config import Config

import config as C

IMMUTABLE = 'public, max-age=31536000, immutable'


def client():
    if not (C.R2_ACCOUNT and C.R2_KEY and C.R2_SECRET):
        sys.exit('R2_ACCOUNT_ID / R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY not set')
    return boto3.client('s3', endpoint_url=f'https://{C.R2_ACCOUNT}.r2.cloudflarestorage.com',
                        aws_access_key_id=C.R2_KEY, aws_secret_access_key=C.R2_SECRET,
                        region_name='auto', config=Config(retries={'max_attempts': 8, 'mode': 'standard'}))


def preflight(s3):
    """Fail in seconds, not after an hour of pulling: list, write and delete one tiny object."""
    try:
        s3.list_objects_v2(Bucket=C.R2_BUCKET, MaxKeys=1)
        s3.put_object(Bucket=C.R2_BUCKET, Key='_preflight.txt', Body=b'ok')
        s3.delete_object(Bucket=C.R2_BUCKET, Key='_preflight.txt')
    except Exception as e:  # noqa: BLE001
        sys.exit(f'R2 preflight failed (check the three R2_* GitHub secrets): {e}')
    print('R2 preflight ok')


def keys(s3, prefix):
    out, tok = {}, None
    while True:
        kw = {'Bucket': C.R2_BUCKET, 'Prefix': prefix}
        if tok:
            kw['ContinuationToken'] = tok
        r = s3.list_objects_v2(**kw)
        for o in r.get('Contents', []):
            out[o['Key']] = o['Size']
        if not r.get('IsTruncated'):
            return out
        tok = r['NextContinuationToken']


def ctype(p):
    return 'application/json' if p.endswith('.json') else 'application/vnd.apache.parquet'


def down_agg(s3):
    for k in keys(s3, 'agg/'):
        p = os.path.join(C.WORK, k)
        if not os.path.exists(p):
            os.makedirs(os.path.dirname(p), exist_ok=True)
            s3.download_file(C.R2_BUCKET, k, p)


def down_raw(s3, months):
    """Fetch the stored raw day files of these months, so re-aggregating a month never drops days the current run
    did not re-pull (the 35-day window starts mid-month; without this, Nov 1-9 2026 were lost on Dec 15 2026)."""
    n = 0
    for ym in months:
        for k in keys(s3, f'raw/{ym}/'):
            p = os.path.join(C.WORK, k)
            if not os.path.exists(p):
                os.makedirs(os.path.dirname(p), exist_ok=True)
                s3.download_file(C.R2_BUCKET, k, p); n += 1
    print('raw days fetched from R2:', n, flush=True)


def up_dir_months(s3, base, prefix, months):
    for ym in months:
        for root, _, fs in os.walk(base):
            for f in fs:
                if f.startswith(ym) or os.path.basename(root) == ym:
                    p = os.path.join(root, f)
                    k = prefix + os.path.relpath(p, base).replace(os.sep, '/')
                    s3.upload_file(p, C.R2_BUCKET, k, ExtraArgs={'ContentType': ctype(p)})


def publish(s3, out_dir=None, name='manifest.json'):
    """Upload one build (data first, manifest last). Prune serve/ files that no manifest references:
    manifest.json (live, 2017+) and manifest-test.json (test, full history) share the hashed files they have in common."""
    out_dir = out_dir or C.OUT
    man = json.load(open(os.path.join(out_dir, 'manifest.json')))
    have = keys(s3, 'serve/')
    for rel in man['files'].values():
        k = 'serve/' + rel
        if k not in have:                                 # hashed name: if it exists, it is identical
            s3.upload_file(os.path.join(out_dir, rel), C.R2_BUCKET, k,
                           ExtraArgs={'ContentType': ctype(rel), 'CacheControl': IMMUTABLE})
    # keep the previous version of this manifest's files one more cycle so open browser tabs do not 404 mid-session
    prev = set()
    try:
        prev = set(json.loads(s3.get_object(Bucket=C.R2_BUCKET, Key='serve/' + name)['Body'].read())['files'].values())
    except Exception:  # noqa: BLE001 (first publish)
        pass
    s3.upload_file(os.path.join(out_dir, 'manifest.json'), C.R2_BUCKET, 'serve/' + name,
                   ExtraArgs={'ContentType': 'application/json', 'CacheControl': 'no-cache'})
    keep = set(man['files'].values()) | prev
    for k in keys(s3, 'serve/'):
        if os.path.basename(k).startswith('manifest') and k.endswith('.json'):
            keep.add(k[len('serve/'):])
            if k != 'serve/' + name:
                keep |= set(json.loads(s3.get_object(Bucket=C.R2_BUCKET, Key=k)['Body'].read())['files'].values())
    for k in have:
        if k[len('serve/'):] not in keep:
            s3.delete_object(Bucket=C.R2_BUCKET, Key=k)
    print('published', name, man['data_through'], man['first_day'])


SITE_TYPES = {'html': 'text/html; charset=utf-8', 'js': 'text/javascript; charset=utf-8', 'css': 'text/css; charset=utf-8',
              'json': 'application/json', 'svg': 'image/svg+xml', 'png': 'image/png'}


def up_site(s3, folder, prefix):
    """Mirror a local site folder to an R2 prefix (upload all, delete keys no longer present)."""
    have, keep = keys(s3, prefix), set()
    for root, _, fs in os.walk(folder):
        for f in fs:
            p = os.path.join(root, f)
            k = prefix + os.path.relpath(p, folder).replace(os.sep, '/')
            keep.add(k)
            ct = SITE_TYPES.get(f.rsplit('.', 1)[-1].lower(), 'application/octet-stream')
            s3.upload_file(p, C.R2_BUCKET, k, ExtraArgs={'ContentType': ct, 'CacheControl': 'no-cache'})
    for k in have:
        if k not in keep:
            s3.delete_object(Bucket=C.R2_BUCKET, Key=k)
    print('site', folder, '->', prefix, len(keep), 'files')


def promote(s3, src='app-test/', dst='app/'):
    """Copy the test site over the live site (server-side copies), then drop live keys the test site no longer has."""
    srck, dstk = keys(s3, src), keys(s3, dst)
    if not srck:
        sys.exit('nothing under ' + src)
    keep = set()
    for k in srck:
        nk = dst + k[len(src):]
        keep.add(nk)
        s3.copy_object(Bucket=C.R2_BUCKET, Key=nk, CopySource={'Bucket': C.R2_BUCKET, 'Key': k}, MetadataDirective='COPY')
    for k in dstk:
        if k not in keep:
            s3.delete_object(Bucket=C.R2_BUCKET, Key=k)
    print('promoted', len(keep), 'files', src, '->', dst)


if __name__ == '__main__':
    cmd, args = sys.argv[1], sys.argv[2:]
    s3 = client()
    if cmd == 'down-agg':
        down_agg(s3)
    elif cmd == 'up-agg':
        up_dir_months(s3, C.AGG, 'agg/', args)
    elif cmd == 'up-raw':
        up_dir_months(s3, C.RAW, 'raw/', args)
    elif cmd == 'publish':
        publish(s3)
    elif cmd == 'up-site':
        up_site(s3, args[0], args[1])
    elif cmd == 'promote':
        promote(s3)

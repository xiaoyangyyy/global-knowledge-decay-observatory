import sys, sqlite3, tarfile, re, hashlib, ipaddress
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree as ET
from email.utils import parsedate_to_datetime
from collections import Counter
from datetime import timezone
DOI='https://doi.org/10.7488/ds/230'
LICENSE='https://opendatacommons.org/licenses/by/1-0/'
CREDIT='Tobin, Richard; Grover, Claire; Zhou, Ke. (2015). Hiberlink project data, 1997–2012 [dataset]. University of Edinburgh. '+DOI
def check_url(url):
    if not re.match('^https?://',url,re.I):return 'other_scheme'
    if re.search(r'[\s<>\x00-\x1f\\"]',url):return 'invalid_chars'
    if re.search(r'[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}',url):return 'email_like'
    try:
        p=urlsplit(url)
        hostname=p.hostname
        if not hostname or p.port == 0 or '.' not in hostname or p.username is not None:return 'bad_host_or_userinfo'
        if any(s.startswith('-') or s.endswith('-') or len(s)>63 for s in hostname.split('.')):return 'invalid_label'
        if not re.fullmatch('[a-z0-9.-]+',hostname) or '..' in hostname or hostname.startswith('.'):return 'bad_host'
        try:
            ipaddress.ip_address(hostname)
            return 'numeric_host'
        except ValueError:pass
        if re.search(r'(?i)[?&](?:access_token|key|sessionid|auth|sid|signature|token|password|email|api_key|phpsessid)=',url):return 'sensitive_param'
        return None
    except ValueError:return 'url_error'


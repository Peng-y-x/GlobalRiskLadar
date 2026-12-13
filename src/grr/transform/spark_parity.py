"""Strict bounded parity checks; deliberately separate from production transforms."""
from datetime import date,datetime,timezone
import math


def normalized(value):
    if hasattr(value,'asDict'):value=value.asDict(recursive=True)
    if isinstance(value,datetime):return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc).isoformat().replace('+00:00','Z')
    if type(value) is date:return value.isoformat()
    if isinstance(value,dict):return {k:normalized(v) for k,v in value.items()}
    if isinstance(value,list):return [normalized(v) for v in value]
    return value


def compare_rows(expected,actual,keys,exact,floats):
    def indexed(rows):
        result={}
        for row in rows:
            key=tuple(row[k] for k in keys)
            if key in result:raise ValueError('Duplicate parity key: '+str(key))
            result[key]=row
        return result
    e,a=indexed(expected),indexed(actual)
    if set(e)!=set(a):raise ValueError('Parity key mismatch: missing='+str(list(set(e)-set(a))[:4])+' extra='+str(list(set(a)-set(e))[:4]))
    max_error=0
    for key in e:
        for field in exact+floats:
            if field not in e[key] or field not in a[key]:raise ValueError('Missing parity column: '+field)
        for field in exact:
            left,right=e[key][field],a[key][field]
            if type(left) is not type(right) or left!=right:raise ValueError('Exact parity mismatch '+str(key)+' '+field+': '+str(left)+' != '+str(right))
        for field in floats:
            x,y=e[key][field],a[key][field]
            if isinstance(x,list) or isinstance(y,list):
                if not isinstance(x,list) or not isinstance(y,list) or len(x)!=len(y):raise ValueError('Driver array length mismatch: '+field)
                pairs=zip(x,y)
            else:pairs=[(x,y)]
            for left,right in pairs:
                if left is None or right is None:
                    if left is not right:raise ValueError('Null parity mismatch '+str(key)+' '+field)
                elif type(left) not in (int,float) or type(right) not in (int,float) or not math.isclose(left,right,abs_tol=1e-9,rel_tol=1e-9):
                    raise ValueError('Float parity mismatch '+str(key)+' '+field+': '+str(left)+' != '+str(right))
                else:max_error=max(max_error,abs(left-right))
    return dict(rows=len(e),key_mismatches=0,exact_count_and_reason_mismatches=0,null_mismatches=0,maximum_numeric_absolute_error=max_error,absolute_tolerance=1e-9,relative_tolerance=1e-9)

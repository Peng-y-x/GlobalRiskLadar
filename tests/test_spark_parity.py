"""Guard the comparator and ensure production code stays native and lazy."""
import ast
from datetime import date,datetime,timezone,timedelta
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT/'src'))
from grr.transform.spark_parity import normalized,compare_rows


class SparkParityTests(unittest.TestCase):
    def check(self,expected,actual,exact=None,floats=None):
        return compare_rows(expected,actual,['key'],exact or [],floats or [])

    def test_exact_counts_and_tolerated_float_difference(self):
        result=self.check([dict(key='a',n=3,x=0.2)],[dict(key='a',n=3,x=0.2+1e-12)],['n'],['x'])
        self.assertEqual(result['rows'],1);self.assertEqual(result['key_mismatches'],0)

    def test_missing_or_extra_keys_rejected(self):
        with self.assertRaisesRegex(ValueError,'key mismatch'):self.check([dict(key='a')],[dict(key='b')])

    def test_duplicate_keys_rejected(self):
        with self.assertRaisesRegex(ValueError,'Duplicate'):self.check([dict(key='a')]*2,[dict(key='a')])

    def test_boolean_is_not_an_integer_count(self):
        with self.assertRaisesRegex(ValueError,'Exact'):self.check([dict(key='a',n=1)],[dict(key='a',n=True)],['n'])

    def test_missing_column_is_not_a_null_value(self):
        with self.assertRaisesRegex(ValueError,'Missing parity column'):self.check([dict(key='a',x=None)],[dict(key='a')],floats=['x'])

    def test_null_cannot_be_replaced_with_zero(self):
        with self.assertRaisesRegex(ValueError,'Null'):self.check([dict(key='a',x=None)],[dict(key='a',x=0)],floats=['x'])

    def test_out_of_tolerance_value_rejected(self):
        with self.assertRaisesRegex(ValueError,'Float'):self.check([dict(key='a',x=1.)],[dict(key='a',x=1.01)],floats=['x'])

    def test_nonfinite_numbers_rejected(self):
        for x in (float('nan'),float('inf')):
            with self.assertRaisesRegex(ValueError,'Float'):self.check([dict(key='a',x=0)],[dict(key='a',x=x)],floats=['x'])

    def test_driver_array_length_must_match(self):
        with self.assertRaisesRegex(ValueError,'length'):self.check([dict(key='a',x=[1,2])],[dict(key='a',x=[1])],floats=['x'])

    def test_null_driver_contributions_are_preserved(self):
        self.assertEqual(self.check([dict(key='a',x=[1,None])],[dict(key='a',x=[1.,None])],floats=['x'])['rows'],1)

    def test_date_and_UTC_normalization(self):
        row=normalized(dict(day=date(2026,11,28),time=datetime(2026,11,28,19,tzinfo=timezone(timedelta(hours=-5)))))
        self.assertEqual(row,dict(day='2026-11-28',time='2026-11-29T00:00:00Z'))

    def test_production_transforms_use_no_driver_collection_or_python_UDF(self):
        tree=ast.parse((ROOT/'src/grr/transform/spark_scoring.py').read_text())
        imports=[node.module for node in ast.walk(tree) if isinstance(node,ast.ImportFrom)]
        self.assertEqual(imports,['pyspark.sql'])
        for node in ast.walk(tree):
            if isinstance(node,ast.Call) and isinstance(node.func,ast.Attribute):
                self.assertNotIn(node.func.attr,('collect','toPandas','toLocalIterator','udf','pandas_udf','createDataFrame','read','write'))
                if node.func.attr=='count':self.assertIsInstance(node.func.value,ast.Name);self.assertEqual(node.func.value.id,'F')


if __name__=='__main__':unittest.main()

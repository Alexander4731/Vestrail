import copy
import unittest
from evaluate import compare, digest, FORMAT, summarize, validate_compiled_identity


class Contract(unittest.TestCase):
    def setUp(self):
        h = digest(b"fixture")
        self.run_a = dict(schema=FORMAT, model="not_applicable", plan=["one","two"], denominator=2,
                          fixture=h,grader=h,artifact=h, platform=dict(GOVERSION="go-fixture",GOOS="test",GOARCH="test"),
                          execution="completed", commands=[dict(argv=["build"],exit_code=0),dict(argv=["run"],exit_code=0)],
                          results=[dict(id="one",status="pass"),dict(id="two",status="pass")])
        self.run_b = copy.deepcopy(self.run_a)

    def test_artifact_is_a_variable(self):
        self.run_b["artifact"] = digest(b"candidate")
        self.run_b["results"][1]["status"]="skip"
        out=compare(self.run_a,self.run_b)
        self.assertEqual((out["denominator"],out["candidate"]["pass"],out["candidate"]["skip"]),(2,1,1))

    def test_missing_not_pass(self):
        self.run_b["results"].pop()
        self.assertEqual(summarize(self.run_b)[0]["missing"],1)
        with self.assertRaises(ValueError): compare(self.run_a,self.run_b)

    def test_duplicate_result(self):
        self.run_b["results"].append(self.run_b["results"][0])
        with self.assertRaises(ValueError): summarize(self.run_b)

    def test_mismatch(self):
        for key in ("grader","fixture"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                compare(self.run_a,{**self.run_b,key:digest(b"different")})

    def test_incomplete(self):
        with self.assertRaises(ValueError): compare(self.run_a,{**self.run_b,"execution":"interrupted"})

    def test_compiled_identity_mismatch(self):
        record = (digest(b"x")[7:],digest(b"grader")[7:])
        for observations in ([],[record,record],[record]):
            with self.subTest(observations=observations), self.assertRaises(ValueError):
                validate_compiled_identity(observations,b"changed",b"grader")

    def test_missing_exit_status(self):
        with self.assertRaises(ValueError): summarize({**self.run_a,"commands":[]})

    def test_duplicate_plan_and_unknown_ids(self):
        with self.assertRaises(ValueError): summarize({**self.run_b,"plan":["one","one"]})
        self.run_b["results"][0]["id"]="other"
        with self.assertRaises(ValueError): summarize(self.run_b)

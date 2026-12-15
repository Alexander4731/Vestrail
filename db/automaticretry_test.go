package db

import "testing"

func TestAutomaticRetryPolicyClamped(t *testing.T) {
	p := (AutomaticRetryPolicy{Attempts: -1, IntervalMS: -1, RequestTimeoutMS: 9999999, NotifyIntervalMS: -1}).Clamped()
	if p.Attempts != 20 || p.IntervalMS != 5000 || p.RequestTimeoutMS != 300000 || p.NotifyIntervalMS != 300000 {
		t.Fatalf("policy=%+v", p)
	}
	global := LLMRetryPolicy{Automatic: &AutomaticRetryPolicy{Enabled: true, Attempts: 9999999}}
	if got := global.Clamped(); got.Automatic.Attempts != 10000 || global.Automatic.Attempts != 9999999 {
		t.Fatal("clamp mutated input")
	}
}

func TestAutomaticRetryPolicyRoundTrip(t *testing.T) {
	d, err := Open(testDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	const taskID int64 = 987654321
	t.Cleanup(func() { d.Exec(`DELETE FROM settings WHERE key=$1`, taskAutomaticRetryKey(taskID)) })
	want := (AutomaticRetryPolicy{Enabled: true, Attempts: 7, IntervalMS: 1234, Notify: true}).Clamped()
	if err := d.SetTaskAutomaticRetryPolicy(taskID, &want); err != nil {
		t.Fatal(err)
	}
	got, err := d.TaskAutomaticRetryPolicy(t.Context(), taskID)
	if err != nil || got == nil || *got != want {
		t.Fatalf("policy=%+v err=%v", got, err)
	}
	if err := d.SetTaskAutomaticRetryPolicy(taskID, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := d.TaskAutomaticRetryPolicy(t.Context(), taskID); err != nil || got != nil {
		t.Fatalf("inherit=%+v err=%v", got, err)
	}
}

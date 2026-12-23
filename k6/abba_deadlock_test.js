import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8081';
const ACCOUNT_A = '11111111-1111-1111-1111-111111111111';
const ACCOUNT_B = '22222222-2222-2222-2222-222222222222';

const transferOk = new Counter('transfer_ok');
const transferUnexpected = new Counter('transfer_unexpected');

export const options = {
    scenarios: {
        abba_collision: {
            executor: 'per-vu-iterations',
            vus: 10,
            iterations: 2,
            maxDuration: '30s',
        },
    },
    thresholds: {
        transfer_ok: ['count==20'],
        transfer_unexpected: ['count==0'],
    },
};

export function setup() {
    return { runId: Date.now() };
}

export default function (data) {
    const isForward = __VU % 2 === 1;
    const source = isForward ? ACCOUNT_A : ACCOUNT_B;
    const dest = isForward ? ACCOUNT_B : ACCOUNT_A;
    const idemKey = `k6-abba-${data.runId}-vu${__VU}-i${__ITER}`;

    const res = http.post(
        `${BASE_URL}/api/v1/payments`,
        JSON.stringify({
            sourceAccountId: source,
            destinationAccountId: dest,
            amount: 10.00,
            currency: 'INR',
        }),
        {
            headers: {
                'Content-Type': 'application/json',
                'Idempotency-Key': idemKey,
            },
        }
    );

    const ok = res.status === 201 || res.status === 200;
    transferOk.add(ok ? 1 : 0);
    transferUnexpected.add(ok ? 0 : 1);

    if (!ok) {
        console.error(`Failed ${isForward ? 'A->B' : 'B->A'} VU=${__VU} status=${res.status}: ${res.body}`);
    }

    check(res, {
        'transfer succeeded (201/200)': () => ok,
    });
}
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://127.0.0.1:8081';
const SOURCE_ACCOUNT = '11111111-1111-1111-1111-111111111111';
const DEST_ACCOUNT = '22222222-2222-2222-2222-222222222222';

const refundOk = new Counter('refund_200_ok');
const refundConflict = new Counter('refund_409_conflict');
const refundUnexpected = new Counter('refund_unexpected');

export const options = {
    scenarios: {
        double_refund_race: {
            executor: 'per-vu-iterations',
            vus: 10,
            iterations: 1,
            maxDuration: '30s',
        },
    },
    thresholds: {
        refund_200_ok: ['count==1'],
        refund_409_conflict: ['count==9'],
        refund_unexpected: ['count==0'],
    },
};

export function setup() {
    const res = http.post(
        `${BASE_URL}/api/v1/payments`,
        JSON.stringify({
            sourceAccountId: SOURCE_ACCOUNT,
            destinationAccountId: DEST_ACCOUNT,
            amount: 25.00,
            currency: 'INR',
        }),
        {
            headers: {
                'Content-Type': 'application/json',
                'Idempotency-Key': `k6-refund-race-${Date.now()}`,
            },
        }
    );

    if (res.status !== 201 && res.status !== 200) {
        throw new Error(`Setup payment failed: ${res.status} ${res.body}`);
    }

    const body = res.json();
    const txId = body.id || body.transactionId;
    if (!txId) {
        throw new Error(`Missing id/transactionId in setup response: ${res.body}`);
    }

    console.log(`Created payment for refund race test: txId=${txId}`);
    return { txId };
}

export default function (data) {
    const res = http.post(`${BASE_URL}/api/v1/payments/${data.txId}/refund`, null, {
        headers: { 'Content-Type': 'application/json' },
    });

    // Always add 0/1 so every Counter metric is emitted for threshold checks
    refundOk.add(res.status === 200 ? 1 : 0);
    refundConflict.add(res.status === 409 ? 1 : 0);
    refundUnexpected.add(res.status === 200 || res.status === 409 ? 0 : 1);

    if (res.status !== 200 && res.status !== 409) {
        console.error(`Unexpected status ${res.status} from VU ${__VU}: ${res.body}`);
    }

    check(res, {
        'status is 200 or 409': (r) => r.status === 200 || r.status === 409,
    });
}

export function teardown(data) {
    console.log(`Verify PostgreSQL rows for txId=${data.txId}`);
}
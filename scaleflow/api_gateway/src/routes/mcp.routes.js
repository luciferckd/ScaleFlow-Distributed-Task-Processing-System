const { createHash, randomUUID, timingSafeEqual } = require('node:crypto');
const router = require('express').Router();
const taskService = require('../services/tasks.services');
const logger = require('../utils/logger');

const hash = value => createHash('sha256').update(value).digest();
const validUserId = value => typeof value === 'string' &&
    /^[1-9][0-9]{0,18}$/.test(value) && BigInt(value) <= 9223372036854775807n;

router.post('/tasks', async (req, res) => {
    const token = process.env.MCP_GATEWAY_TOKEN;
    if (!token) return res.sendStatus(404);
    if (!timingSafeEqual(hash(req.get('authorization') || ''), hash(`Bearer ${token}`))) {
        return res.sendStatus(401);
    }

    const { title, payloadJson, userId, idempotencyKey, priority = 3 } = req.body || {};
    const invalidInput = () => res.status(400).json({ code: 'INVALID_ARGUMENT' });
    if (typeof title !== 'string' || !title.trim() || [...title].length > 255 ||
        typeof payloadJson !== 'string' || Buffer.byteLength(payloadJson) > 256 * 1024 ||
        !validUserId(userId) || typeof idempotencyKey !== 'string' ||
        !/^[A-Za-z0-9._:-]{1,128}$/.test(idempotencyKey) ||
        !Number.isInteger(priority) || priority < -2147483648 || priority > 2147483647) {
        return invalidInput();
    }
    try {
        JSON.parse(payloadJson);
    } catch {
        return invalidInput();
    }

    const candidate = req.get('x-request-id');
    const requestId = /^[0-9a-f]{32}$/.test(candidate || '') ? candidate : randomUUID().replaceAll('-', '');
    try {
        const task = await taskService.createTask({
            title,
            payload: payloadJson,
            userId,
            priority,
            idempotency: { key: idempotencyKey, requestHash: hash(JSON.stringify([title, payloadJson, priority])) }
        });
        logger.info('MCP task submission accepted', { event: 'MCP_TASK_SUBMITTED', requestId, taskId: task.taskId });
        return res.status(201).json(task);
    } catch (error) {
        if (error.code === 'MCP_IDEMPOTENCY_CONFLICT') {
            return res.status(409).json({ code: 'CONFLICT' });
        }
        logger.error('MCP task submission failed', { event: 'MCP_TASK_SUBMIT_FAILED', requestId, code: error.code });
        return res.status(503).json({ code: 'DEPENDENCY_UNAVAILABLE' });
    }
});

module.exports = router;

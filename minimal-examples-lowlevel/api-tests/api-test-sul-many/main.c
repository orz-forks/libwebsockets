/*
 * lws-api-test-sul-many
 *
 * This file is made available under the Creative Commons CC0 1.0
 * Universal Public Domain Dedication.
 *
 * Every connection has a few timers, so there are as many as there are
 * connections, and more.  This schedules a lot of them, moves some, cancels
 * some, and checks that
 *
 *  - those left run once each, in order of time, and of those for the same time
 *    the last scheduled is first
 *  - the time it takes does not grow with the square of how many there are
 *  - with lws_service_timers_until(), one that was due later than that waits
 */

#include <libwebsockets.h>
#include <string.h>

#define MANY			100000
/* finding the place by walking the list takes several times this */
#define LIMIT_US		(5 * LWS_US_PER_SEC)

struct item {
	lws_sorted_usec_list_t	sul;
	lws_usec_t		us;
	unsigned int		seq;	/* 0: must not run */
};

static struct lws_context *cx;
static struct item *items;
static lws_usec_t last_us;
static unsigned int ran, wrong, last_seq, seq, seed = 1;

static unsigned int
rnd(void)
{
	/* the same ones each time */
	seed = seed * 1103515245u + 12345u;

	return (seed >> 8) & 0xffff;
}

static void
item_cb(lws_sorted_usec_list_t *sul)
{
	struct item *i = lws_container_of(sul, struct item, sul);

	if (!i->seq || i->us < last_us ||
	    (i->us == last_us && i->seq > last_seq))
		wrong++;

	last_us = i->us;
	last_seq = i->seq;
	i->seq = 0;
	ran++;
}

/* at an absolute time, so that some have the same one */

static void
item_schedule(struct item *i, lws_usec_t base)
{
	i->us = base + (lws_usec_t)(rnd() % 20000);
	i->seq = ++seq;
	i->sul.cb = item_cb;
	i->sul.us = i->us;
	lws_sul2_schedule(cx, 0, LWSSULLI_MISS_IF_SUSPENDED, &i->sul);
}

static int
test_many(void)
{
	lws_usec_t start = lws_now_usecs(), took;
	unsigned int n, left = 0;

	for (n = 0; n < MANY; n++)
		item_schedule(&items[n], start);

	for (n = 0; n < MANY; n++)
		switch (rnd() % 3) {
		case 0:
			item_schedule(&items[n], start);
			break;
		case 1:
			lws_sul_cancel(&items[n].sul);
			items[n].seq = 0;
			break;
		}

	for (n = 0; n < MANY; n++)
		left += !!items[n].seq;

	took = lws_now_usecs() - start;

	while (ran < left && lws_now_usecs() - start < 4 * LIMIT_US)
		if (lws_service(cx, -1) < 0)
			break;

	lwsl_user("%u timers, %u left, %u ran, %u out of order, set in %d ms\n",
		  MANY, left, ran, wrong, (int)(took / LWS_US_PER_MS));

	return ran != left || wrong || took > LIMIT_US;
}

static int
test_until(void)
{
	lws_usec_t polled = lws_now_usecs();
	int n, early;

	ran = 0;
	item_schedule(&items[0], polled + 1);

	/* the loop is busy until after it was due */
	while (lws_now_usecs() <= items[0].us)
		;

	lws_service_timers_until(cx, 0, polled);
	for (n = 0; n < 3; n++)
		lws_service(cx, -1);
	early = (int)ran;

	lws_service_timers_until(cx, 0, lws_now_usecs());
	for (n = 0; n < 3; n++)
		lws_service(cx, -1);

	lwsl_user("due since the last poll: ran %d times before the next, %u "
		  "after\n", early, ran);

	lws_service_timers_until(cx, 0, 0);

	return early || ran != 1;
}

int
main(int argc, const char **argv)
{
	struct lws_context_creation_info info;
	int fail = 1;

	memset(&info, 0, sizeof info);
	lws_cmdline_option_handle_builtin(argc, argv, &info);

	lwsl_user("LWS API selftest: many timers\n");

	info.options |= LWS_SERVER_OPTION_EXPLICIT_VHOSTS;
	info.port = CONTEXT_PORT_NO_LISTEN;

	cx = lws_create_context(&info);
	if (!cx) {
		lwsl_err("lws init failed\n");
		return 1;
	}

	items = calloc(MANY, sizeof(*items));
	if (items) {
		fail = test_many();
		fail |= test_until();
	}

	lws_context_destroy(cx);
	free(items);

	lwsl_user("Completed: %s\n", fail ? "FAIL" : "PASS");

	return fail;
}

// Run with tsc --strict --noEmit crates/ca-public/tests/login.ts.
import type { Login } from "../schema/api";

const password = { username: "test", password: "example" };
const token = { token: "example" };
declare function acceptsLogin(args: Login): void;
const mixed = { ...password, ...token };

acceptsLogin({});
acceptsLogin(password);
acceptsLogin(token);
// @ts-expect-error Credentials must remain exclusive even through a variable.
acceptsLogin(mixed);
// @ts-expect-error A token cannot accompany a username.
acceptsLogin({ ...token, username: "test" });
// @ts-expect-error A token cannot accompany a password.
acceptsLogin({ ...token, password: "example" });

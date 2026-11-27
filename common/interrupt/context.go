package interrupt

import "context"

type contextKeyIsExternalConnection struct{}

func ContextWithIsExternalConnection(ctx context.Context, isExternal bool) context.Context {
	return context.WithValue(ctx, contextKeyIsExternalConnection{}, isExternal)
}

func IsExternalConnectionFromContext(ctx context.Context) bool {
	isExternal, _ := ctx.Value(contextKeyIsExternalConnection{}).(bool)
	return isExternal
}

type contextKeyIsProviderConnection struct{}

func ContextWithIsProviderConnection(ctx context.Context) context.Context {
	return context.WithValue(ctx, contextKeyIsProviderConnection{}, true)
}

func IsProviderConnectionFromContext(ctx context.Context) bool {
	return ctx.Value(contextKeyIsProviderConnection{}) != nil
}

type contextKeyIsURLTestConnection struct{}

func ContextWithIsURLTestConnection(ctx context.Context) context.Context {
	return context.WithValue(ctx, contextKeyIsURLTestConnection{}, true)
}

func IsURLTestConnectionFromContext(ctx context.Context) bool {
	return ctx.Value(contextKeyIsURLTestConnection{}) != nil
}

// IsUninterruptibleConnectionFromContext reports whether a connection belongs to a
// provider or a URL test, which outbound groups never interrupt on selection changes.
func IsUninterruptibleConnectionFromContext(ctx context.Context) bool {
	return IsProviderConnectionFromContext(ctx) || IsURLTestConnectionFromContext(ctx)
}

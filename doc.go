// Package bcn embeds Bazaar Compute Node (BCN) as an in-process Go library.
//
// Core packages in github.com/yuchanns/bazaar-compute-node carry zero SQL drivers,
// zero ORM dependencies, zero file-logging side effects, and zero implicit disk
// plugin loading. Host applications inject their own logger, configuration source,
// database pool/router, plugin source (via WithPluginSource, optionally implementing
// PluginAccessChecker and PluginUpdateChecker), and custom Go-backed Lua host modules
// (via WithHostModule).
//
// Basic usage:
//
//	plugins, err := bcn.MemoryPluginSource(myPluginSpec)
//	if err != nil {
//		return err
//	}
//	node, err := bcn.New(
//		bcn.WithHomeDir("/var/lib/my-app/bcn"),
//		bcn.WithLogger(slog.Default()),
//		bcn.WithConfigSource(myConfigSource),
//		bcn.WithDBSource(myDBSource),
//		bcn.WithPluginSource(plugins),
//		bcn.WithHostModule("app.bus", myBusModule),
//	)
//	if err != nil {
//		return err
//	}
//	defer node.Close()
//	return node.Run(ctx)
package bcn

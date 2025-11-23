using System;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Sincronizador.Core;

var builder = WebApplication.CreateBuilder(args);
builder.Services.AddGrpc();
builder.Services.AddSingleton<NodeSyncManager>();

builder.Services.Configure<SyncDriveConfig>(
    builder.Configuration.GetSection("SyncDrive"));


var app = builder.Build();
app.MapGrpcService<SyncServiceImpl>();
app.MapGet("/", () => "SyncDrive running");

app.Lifetime.ApplicationStarted.Register(() =>
{
    // start NodeSyncManager after server starts
    var manager = app.Services.GetRequiredService<NodeSyncManager>();
    manager.Start();
});

app.Run();

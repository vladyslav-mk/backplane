using Backplane.Abstractions;
using Backplane.Common;
using Backplane.HostedServices;
using Backplane.Infrastructure;
using System.Threading.Channels;

namespace Backplane
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            // Add services to the container.

            builder.Services.AddControllers();

            builder.Services.AddSingleton<LocalCache>();

            builder.Services.AddSingleton<IClusterBackplane, RedisBackplane>();
            builder.Services.AddSingleton(_ => Channel.CreateUnbounded<ClusterBackplaneMessage>(new UnboundedChannelOptions
            {
                SingleReader = true,
                AllowSynchronousContinuations = false,
            }));
            builder.Services.AddSingleton<ClusterBackplaneAccessor>();
            builder.Services.AddHostedService<ClusterBackplaneBackgroundService>();

            var app = builder.Build();

            // Configure the HTTP request pipeline.

            app.UseAuthorization();


            app.MapControllers();

            app.Run();
        }
    }
}

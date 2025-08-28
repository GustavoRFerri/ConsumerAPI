using Confluent.Kafka;
using Consumer.DataBase;
using Consumer.DataBase.Entities;
using Consumer.Shared;
using System.Text.Json;

namespace Consumer.Service
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private readonly EmployeeReportDbContext _employeeReportDbContext;

        public Worker(EmployeeReportDbContext employeeReportDbContext, ILogger<Worker> logger)
        {
            _logger = logger;
            _employeeReportDbContext = employeeReportDbContext;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var consumerConfig = new ConsumerConfig()
                {
                    BootstrapServers = "localhost:9092",
                    ClientId = "myconsumerclient",
                    GroupId = "consumer-group",

                    //BootstrapServers = "localhost:9092",
                    //ClientId = "myconsumerclient",
                    //GroupId = "consumer-group",
                    AutoOffsetReset = AutoOffsetReset.Earliest
                };

                using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
                consumer.Subscribe("employeeTopic");

                while (!stoppingToken.IsCancellationRequested)
                {
                    try
                    {
                        var cr = consumer.Consume(TimeSpan.FromSeconds(3));
                        if (cr != null)
                        {
                            var employee = JsonSerializer.Deserialize<Employee>(cr.Message.Value);
                            EmployeeReport employeeReport = new (Guid.NewGuid(), employee.Id, employee.Name, employee.Surname);
                            _employeeReportDbContext.Reports.Add(employeeReport);
                            await _employeeReportDbContext.SaveChangesAsync();
                            _logger.LogInformation($"Consumed message '{cr.Value}' at: '{cr.TopicPartitionOffset}'.");
                        }
                        else
                        {
                            _logger.LogInformation($"Nothing to consume");
                        }
                    }
                    catch (ConsumeException e)
                    {
                        _logger.LogError($"Error occurred: {e.Error.Reason}");
                    }
                }



                await Task.Delay(1000, stoppingToken);
            }
        }
    }
}

using System.ComponentModel.DataAnnotations;

namespace VotingAppWorker
{
    public class RedisOptions
    {
        [Required]
        public string Host { get; set; } = string.Empty;

        public int Port { get; set; } = 6379;

        public string? Password { get; set; }
    }
}
